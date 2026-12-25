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

import java.util.concurrent.CopyOnWriteArrayList;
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
 *       strict {@code D-36} write freshness) and updates the cached latest watch view.</li>
 *   <li>{@code watch(...)} registers a lightweight in-process fan-out listener without opening
 *       additional WebSocket watch streams to the coordinator.</li>
 *   <li>{@code close()} on the shared view is a no-op; {@link #close()} on this hub tears down
 *       the shared watch handle and underlying client after both pools have closed.</li>
 * </ul>
 */
public final class SharedDiscoveryHub implements AutoCloseable {

    private static final Logger LOG = LoggerFactory.getLogger(SharedDiscoveryHub.class);

    private final AtomicBoolean closed = new AtomicBoolean(false);
    private final ManagedDiscoveryClient delegate;
    private final boolean ownsDelegate;
    private final ManagedDiscoveryClient sharedView;
    private final Object stateLock = new Object();
    private final CopyOnWriteArrayList<ManagedDiscoveryClient.WatchListener> subscribers =
            new CopyOnWriteArrayList<ManagedDiscoveryClient.WatchListener>();
    private final ManagedDiscoveryClient.WatchHandle underlyingWatch;
    private volatile ManagedCursor latestCursor;
    private volatile DiscoverySnapshot latestSnapshot;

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
        if (!closed.compareAndSet(false, true)) {
            return;
        }
        subscribers.clear();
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

    private void recordLatestIfNewer(ManagedCursor cursor, DiscoverySnapshot snapshot) {
        synchronized (stateLock) {
            if (latestCursor != null) {
                try {
                    ManagedCursor.Relation rel = latestCursor.validateProgressionTo(cursor);
                    if (rel == ManagedCursor.Relation.DUPLICATE) {
                        return;
                    }
                } catch (ManagedProtocolException e) {
                    if (e.getKind() == ManagedProtocolException.Kind.INDEX_REGRESSION
                            || (e.getKind() == ManagedProtocolException.Kind.DATABASE_REGRESSION
                            && cursor.databaseId() == null
                            && Long.compareUnsigned(cursor.index(), latestCursor.index()) < 0)) {
                        return;
                    }
                    // Let downstream subscribers/fencers handle any genuine history fork.
                    return;
                }
            }
            latestCursor = cursor;
            latestSnapshot = snapshot;
        }
    }

    private final class HubWatchListener implements ManagedDiscoveryClient.WatchListener {
        @Override
        public void onProjection(ManagedCursor cursor, DiscoverySnapshot snapshot) {
            if (closed.get()) {
                return;
            }
            recordLatestIfNewer(cursor, snapshot);
            for (ManagedDiscoveryClient.WatchListener subscriber : subscribers) {
                try {
                    subscriber.onProjection(cursor, snapshot);
                } catch (Throwable t) {
                    LOG.warn("shared discovery subscriber onProjection failed: {}", t.getMessage());
                }
            }
        }

        @Override
        public void onResnapshotRequired(String reason) {
            if (closed.get()) {
                return;
            }
            for (ManagedDiscoveryClient.WatchListener subscriber : subscribers) {
                try {
                    subscriber.onResnapshotRequired(reason);
                } catch (Throwable t) {
                    LOG.warn("shared discovery subscriber onResnapshotRequired failed: {}", t.getMessage());
                }
            }
        }

        @Override
        public void onViewStale(long silenceMillis) {
            if (closed.get()) {
                return;
            }
            for (ManagedDiscoveryClient.WatchListener subscriber : subscribers) {
                try {
                    subscriber.onViewStale(silenceMillis);
                } catch (Throwable t) {
                    LOG.warn("shared discovery subscriber onViewStale failed: {}", t.getMessage());
                }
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
            if (closed.get()) {
                return LookupResult.unavailable("client_closed");
            }
            LookupResult result = delegate.lookupFresh(timeoutMs);
            if (result != null && result.isOk()) {
                recordLatestIfNewer(result.cursor(), result.snapshot());
            }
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
            if (closed.get()) {
                throw new IllegalStateException("SharedDiscoveryHub is closed");
            }
            subscribers.add(listener);
            // Replay current cached watch snapshot if already available (and newer than afterCursor).
            ManagedCursor cur = latestCursor;
            DiscoverySnapshot snap = latestSnapshot;
            if (cur != null && snap != null) {
                boolean shouldDeliver = afterCursor == null || afterCursor.isStrictlyOlderThan(cur);
                if (shouldDeliver) {
                    try {
                        listener.onProjection(cur, snap);
                    } catch (Throwable t) {
                        LOG.warn("shared discovery initial replay failed: {}", t.getMessage());
                    }
                }
            }
            return new WatchHandle() {
                private final AtomicBoolean handleClosed = new AtomicBoolean(false);

                @Override
                public void close() {
                    if (handleClosed.compareAndSet(false, true)) {
                        subscribers.remove(listener);
                    }
                }

                @Override
                public boolean isViewStale() {
                    return underlyingWatch != null && underlyingWatch.isViewStale();
                }
            };
        }
    }
}
