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

import java.util.concurrent.TimeUnit;

/**
 * Pure deterministic state machine for gap-free revisioned discovery watches ({@code D-34}, {@code A5}).
 *
 * <p>Mirrors Rust {@code coordinator-client::watch::WatchStateMachine}:
 * <ul>
 *   <li>Establishes baseline view via coherent snapshot.</li>
 *   <li>Ignores exact duplicate events ({@code cursor == currentCursor}).</li>
 *   <li>Rejects index/term/database regressions and scope/authority conflicts.</li>
 *   <li>Triggers resnapshot and discards view on {@code stream_id} change (server restart),
 *       broken {@code previous_cursor} predecessor chain, or explicit {@code ResnapshotRequired}.</li>
 *   <li>Marks the diagnostic view stale after {@code staleThresholdMillis} (default 30s) without a
 *       committed discovery event — transport WS Ping/Pong heartbeats NEVER refresh this clock.</li>
 * </ul>
 */
public final class CoordinatorWatchStateMachine {

    private final String expectedDatabaseId;
    private final ManagedScope scope;
    private final long staleThresholdNanos;
    private final boolean storageNamespacePinned;
    private ManagedCursor currentCursor;
    private ManagedDiscoveryClient.WatchProjection currentProjection;
    private String currentStreamId;
    private long lastActivityNanos;
    private String observedStorageNamespace;
    private boolean resnapshotRequired;
    private boolean viewStale;

    public CoordinatorWatchStateMachine(ManagedScope scope, String expectedDatabaseId, long staleThresholdMillis) {
        this(scope, expectedDatabaseId, staleThresholdMillis, true);
    }

    public CoordinatorWatchStateMachine(
            ManagedScope scope,
            String expectedDatabaseId,
            long staleThresholdMillis,
            boolean storageNamespacePinned
    ) {
        if (scope == null) {
            throw new IllegalArgumentException("scope cannot be null");
        }
        if (staleThresholdMillis <= 0L) {
            throw new IllegalArgumentException("staleThresholdMillis must be > 0");
        }
        this.scope = scope;
        this.expectedDatabaseId = expectedDatabaseId;
        this.staleThresholdNanos = TimeUnit.MILLISECONDS.toNanos(staleThresholdMillis);
        this.storageNamespacePinned = storageNamespacePinned;
    }

    /**
     * Checks silence against {@code nowNanos}. Returns {@code true} on the transition from fresh to
     * stale so the caller can emit a single diagnostic callback.
     */
    public boolean checkSilence(long nowNanos) {
        if (currentCursor == null || resnapshotRequired || viewStale) {
            return false;
        }
        if (nowNanos - lastActivityNanos >= staleThresholdNanos) {
            viewStale = true;
            return true;
        }
        return false;
    }

    public ManagedCursor currentCursor() {
        return currentCursor;
    }

    public ManagedDiscoveryClient.WatchProjection currentProjection() {
        return currentProjection;
    }

    public String currentStreamId() {
        return currentStreamId;
    }

    public boolean isResnapshotRequired() {
        return resnapshotRequired;
    }

    public boolean isViewStale() {
        return viewStale;
    }

    public long silenceMillis(long nowNanos) {
        if (currentCursor == null) {
            return 0L;
        }
        long elapsed = nowNanos - lastActivityNanos;
        return elapsed <= 0L ? 0L : TimeUnit.NANOSECONDS.toMillis(elapsed);
    }

    /**
     * Installs an initial consistent snapshot establishing watch coverage.
     */
    public void onSnapshot(
            ManagedCursor cursor,
            ManagedDiscoveryClient.WatchProjection projection,
            long nowNanos
    ) {
        validateCoherence(cursor, projection);
        if (currentCursor != null) {
            // Even across a resnapshot, cursor must never regress or change lineage.
            currentCursor.validateProgressionTo(cursor);
        }
        this.currentCursor = cursor;
        this.currentProjection = projection;
        this.currentStreamId = null;
        this.resnapshotRequired = false;
        this.viewStale = false;
        this.lastActivityNanos = nowNanos;
    }

    /**
     * Processes one streamed {@code WatchFrame::Event}.
     */
    public EventAction onEvent(
            String streamId,
            ManagedCursor previousCursor,
            ManagedCursor cursor,
            ManagedDiscoveryClient.WatchProjection projection,
            long nowNanos
    ) {
        StrictMc1Json.validateStreamId(streamId);
        if (previousCursor == null || cursor == null || projection == null) {
            throw new ManagedProtocolException(
                    ManagedProtocolException.Kind.INVALID_JSON,
                    "watch event requires non-null previous_cursor, cursor, and payload"
            );
        }
        validateCoherence(cursor, projection);
        previousCursor.validateScope(scope, expectedDatabaseId);

        if (currentCursor == null || resnapshotRequired) {
            discardViewForResnapshot();
            return EventAction.RESNAPSHOT_REQUIRED;
        }

        // Exact duplicate suppression before checking predecessor chain.
        ManagedCursor.Relation rel = currentCursor.validateProgressionTo(cursor);
        if (rel == ManagedCursor.Relation.DUPLICATE) {
            if (currentStreamId != null && !currentStreamId.equals(streamId)) {
                discardViewForResnapshot();
                return EventAction.RESNAPSHOT_REQUIRED;
            }
            if (currentStreamId == null) {
                currentStreamId = streamId;
            }
            return EventAction.IGNORED_DUPLICATE;
        }

        // Server process restart detected via stream_id change -> must resnapshot!
        if (currentStreamId != null && !currentStreamId.equals(streamId)) {
            discardViewForResnapshot();
            return EventAction.RESNAPSHOT_REQUIRED;
        }

        // Broken predecessor chain -> gap detected, must resnapshot!
        if (!currentCursor.equals(previousCursor)) {
            discardViewForResnapshot();
            return EventAction.RESNAPSHOT_REQUIRED;
        }

        // Scope/DataId binding transition from null -> bound requires explicit resnapshot per A5.
        if (currentCursor.databaseId() == null && cursor.databaseId() != null) {
            discardViewForResnapshot();
            return EventAction.RESNAPSHOT_REQUIRED;
        }

        currentStreamId = streamId;
        currentCursor = cursor;
        currentProjection = projection;
        viewStale = false;
        lastActivityNanos = nowNanos;
        return EventAction.DELIVERED;
    }

    /**
     * Handles an explicit {@code WatchFrame::ResnapshotRequired} frame by discarding cached view.
     */
    public void onResnapshotRequired() {
        discardViewForResnapshot();
    }

    private void discardViewForResnapshot() {
        this.currentProjection = null;
        this.currentStreamId = null;
        this.resnapshotRequired = true;
        this.viewStale = true;
    }

    private void validateCoherence(ManagedCursor cursor, ManagedDiscoveryClient.WatchProjection projection) {
        if (cursor == null || projection == null) {
            throw new ManagedProtocolException(
                    ManagedProtocolException.Kind.INVALID_JSON,
                    "cursor and projection cannot be null"
            );
        }
        cursor.validateScope(scope, expectedDatabaseId);
        if (projection.kind() == ManagedDiscoveryClient.WatchProjection.Kind.ACTIVE) {
            ManagedBinding binding = projection.binding();
            if (storageNamespacePinned) {
                if (!binding.scope().equals(scope)) {
                    throw new ManagedProtocolException(
                            ManagedProtocolException.Kind.SCOPE_MISMATCH,
                            "binding scope does not match discovery scope"
                    );
                }
            } else {
                if (!binding.scope().authorityId().equals(scope.authorityId())
                        || !binding.scope().cluster().equals(scope.cluster())) {
                    throw new ManagedProtocolException(
                            ManagedProtocolException.Kind.SCOPE_MISMATCH,
                            "binding authority/cluster does not match discovery scope"
                    );
                }
                String ns = binding.scope().storageNamespace();
                if (observedStorageNamespace == null) {
                    if (!CoordinatorDiscoveryConfig.UNBOUND_STORAGE_NAMESPACE.equals(ns)) {
                        observedStorageNamespace = ns;
                    }
                } else if (!observedStorageNamespace.equals(ns)) {
                    throw new ManagedProtocolException(
                            ManagedProtocolException.Kind.SCOPE_MISMATCH,
                            "binding storage_namespace drifted unexpectedly"
                    );
                }
            }
            if (expectedDatabaseId != null && !expectedDatabaseId.equals(binding.databaseId())) {
                throw new ManagedProtocolException(
                        ManagedProtocolException.Kind.DATABASE_MISMATCH,
                        "binding database_id does not match expected database_id"
                );
            }
            if (cursor.databaseId() != null && !cursor.databaseId().equals(binding.databaseId())) {
                throw new ManagedProtocolException(
                        ManagedProtocolException.Kind.DATABASE_MISMATCH,
                        "cursor database_id does not match binding database_id"
                );
            }
        }
    }

    public enum EventAction {
        DELIVERED,
        IGNORED_DUPLICATE,
        RESNAPSHOT_REQUIRED
    }
}
