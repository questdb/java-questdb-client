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

import java.util.Objects;
import java.util.Random;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.TimeUnit;

/**
 * Pure deterministic state machine for gap-free revisioned discovery watches ({@code D-34}, {@code A5},
 * Wave T unified {@link DiscoverySnapshot}).
 *
 * <p>Invariants:
 * <ul>
 *   <li>Establishes baseline view via coherent snapshot.</li>
 *   <li>Ignores exact duplicate events ({@code cursor == currentCursor}) after verifying canonical
 *       topology equivalence ({@link DiscoverySnapshot#sameCanonicalTopology(DiscoverySnapshot)},
 *       invariant to per-reply CSPRNG replica shuffling).</li>
 *   <li>Rejects index/term/database regressions and authority/cluster/storage_namespace conflicts,
 *       dynamically pinning unpinned scope fields on first verified observation.</li>
 *   <li>Triggers resnapshot and discards view on {@code stream_id} change (server restart),
 *       broken {@code previous_cursor} predecessor chain, or explicit {@code ResnapshotRequired}.</li>
 *   <li>Marks the diagnostic view stale after {@code staleThresholdMillis} (default 30s) without a
 *       committed discovery event — transport WS Ping/Pong heartbeats NEVER refresh this clock.</li>
 * </ul>
 */
public final class CoordinatorWatchStateMachine {

    /**
     * Target reconnect cadence during a planned Primary upgrade window ({@code U-20a}):
     * {@code 200ms ± 50ms} (uniformly sampled in {@code [150, 250]} ms).
     */
    public static final long PLANNED_UPGRADE_RECONNECT_BASE_MILLIS = 200L;
    public static final long PLANNED_UPGRADE_RECONNECT_JITTER_MILLIS = 50L;
    /**
     * Maximum duration of tight {@code 200ms ± 50ms} reconnect pacing after entering a
     * {@code planned_upgrade} window before reverting to normal exponential backoff ({@code U-20a}).
     */
    public static final long PLANNED_UPGRADE_RECONNECT_WINDOW_MILLIS = 30_000L;
    public static final long PLANNED_UPGRADE_RECONNECT_WINDOW_NANOS =
            TimeUnit.MILLISECONDS.toNanos(PLANNED_UPGRADE_RECONNECT_WINDOW_MILLIS);

    private final String expectedAuthorityId;
    private final String expectedCluster;
    private final String expectedDatabaseId;
    private final String expectedStorageNamespace;
    private final long staleThresholdNanos;
    private ManagedCursor currentCursor;
    private DiscoverySnapshot currentSnapshot;
    private String currentStreamId;
    private long lastActivityNanos;
    private DiscoverySnapshot lastCommittedSnapshot;
    private String observedAuthorityId;
    private String observedCluster;
    private String observedStorageNamespace;
    private boolean pendingStaleOnDiscard;
    private volatile boolean plannedUpgradeActive;
    private volatile boolean plannedUpgradeWindowActive;
    private volatile long plannedUpgradeWindowStartNanos;
    private boolean resnapshotRequired;
    private volatile long staleDeadlineNanos;
    private volatile boolean viewStale;

    public CoordinatorWatchStateMachine(ManagedScope scope, String expectedDatabaseId, long staleThresholdMillis) {
        this(scope, expectedDatabaseId, staleThresholdMillis, true);
    }

    public CoordinatorWatchStateMachine(
            ManagedScope scope,
            String expectedDatabaseId,
            long staleThresholdMillis,
            boolean storageNamespacePinned
    ) {
        this(
                scope == null ? null : scope.authorityId(),
                scope == null ? null : scope.cluster(),
                (scope != null && storageNamespacePinned) ? scope.storageNamespace() : null,
                expectedDatabaseId,
                staleThresholdMillis
        );
        if (scope == null) {
            throw new IllegalArgumentException("scope cannot be null");
        }
    }

    public CoordinatorWatchStateMachine(
            String expectedAuthorityId,
            String expectedCluster,
            String expectedStorageNamespace,
            String expectedDatabaseId,
            long staleThresholdMillis
    ) {
        if (staleThresholdMillis <= 0L) {
            throw new IllegalArgumentException("staleThresholdMillis must be > 0");
        }
        this.expectedAuthorityId = expectedAuthorityId;
        this.expectedCluster = expectedCluster;
        this.expectedStorageNamespace = expectedStorageNamespace;
        this.expectedDatabaseId = expectedDatabaseId;
        this.staleThresholdNanos = TimeUnit.MILLISECONDS.toNanos(staleThresholdMillis);
    }

    /**
     * Checks silence against {@code nowNanos}. Returns {@code true} on the transition from fresh to
     * stale so the caller can emit a single diagnostic callback. Also returns {@code true} once when
     * an {@link #onEvent} or {@link #onSnapshot} call discarded a previously fresh view whose silence
     * had already reached {@code staleThresholdMillis}.
     */
    public boolean checkSilence(long nowNanos) {
        if (pendingStaleOnDiscard) {
            pendingStaleOnDiscard = false;
            return true;
        }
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

    public DiscoverySnapshot currentSnapshot() {
        return currentSnapshot;
    }

    public String currentStreamId() {
        return currentStreamId;
    }

    /**
     * Returns a jittered reconnect delay in {@code [150, 250]} ms ({@code 200ms ± 50ms}) for the
     * planned Primary upgrade reconnect window ({@code U-20a}).
     */
    public static long plannedUpgradeReconnectDelayMillis() {
        long min = PLANNED_UPGRADE_RECONNECT_BASE_MILLIS - PLANNED_UPGRADE_RECONNECT_JITTER_MILLIS;
        long span = 2L * PLANNED_UPGRADE_RECONNECT_JITTER_MILLIS + 1L;
        return min + ThreadLocalRandom.current().nextLong(span);
    }

    /**
     * Deterministic-RNG overload of {@link #plannedUpgradeReconnectDelayMillis()}.
     */
    public static long plannedUpgradeReconnectDelayMillis(Random random) {
        long min = PLANNED_UPGRADE_RECONNECT_BASE_MILLIS - PLANNED_UPGRADE_RECONNECT_JITTER_MILLIS;
        long span = 2L * PLANNED_UPGRADE_RECONNECT_JITTER_MILLIS + 1L;
        long offset = (random.nextLong() & Long.MAX_VALUE) % span;
        return min + offset;
    }

    public boolean isPlannedUpgradeActive() {
        return plannedUpgradeActive;
    }

    /**
     * Returns {@code true} if a {@code planned_upgrade} episode has started and has not yet been
     * superseded by a non-{@code planned_upgrade} snapshot (survives intermediate resnapshots).
     */
    public boolean isPlannedUpgradeWindowActive() {
        return plannedUpgradeWindowActive;
    }

    /**
     * Returns {@code true} while a {@code planned_upgrade} episode is active and {@code nowNanos}
     * is still within {@link #PLANNED_UPGRADE_RECONNECT_WINDOW_MILLIS} (30s) of its start.
     */
    public boolean isWithinPlannedUpgradeWindow(long nowNanos) {
        if (!plannedUpgradeWindowActive) {
            return false;
        }
        long startNanos = plannedUpgradeWindowStartNanos;
        return plannedUpgradeWindowActive
                && (nowNanos - startNanos) < PLANNED_UPGRADE_RECONNECT_WINDOW_NANOS;
    }

    public boolean isResnapshotRequired() {
        return resnapshotRequired;
    }

    /**
     * Thread-safe check of whether silence has exceeded {@code staleThresholdMillis} at
     * {@code nowNanos} even before the watch thread next polls {@link #checkSilence(long)}.
     */
    public boolean isSilenceExceeded(long nowNanos) {
        long deadline = staleDeadlineNanos;
        return deadline != 0L && nowNanos - deadline >= 0L;
    }

    public boolean isViewStale() {
        return viewStale;
    }

    public String pinnedAuthorityId() {
        return expectedAuthorityId != null ? expectedAuthorityId : observedAuthorityId;
    }

    public String pinnedCluster() {
        return expectedCluster != null ? expectedCluster : observedCluster;
    }

    public String pinnedStorageNamespace() {
        return expectedStorageNamespace != null ? expectedStorageNamespace : observedStorageNamespace;
    }

    public EventAction onEvent(
            String streamId,
            ManagedCursor previousCursor,
            ManagedCursor cursor,
            DiscoverySnapshot snapshot,
            long nowNanos
    ) {
        StrictMc1Json.validateStreamId(streamId);
        if (previousCursor == null || cursor == null || snapshot == null) {
            throw new ManagedProtocolException(
                    ManagedProtocolException.Kind.INVALID_JSON,
                    "watch event requires non-null previous_cursor, cursor, and payload"
            );
        }
        validateCoherenceReadOnly(cursor, snapshot);
        validateCursorScopeReadOnly(previousCursor);

        final ManagedCursor.Relation stepRel;
        try {
            stepRel = previousCursor.validateProgressionTo(cursor);
        } catch (ManagedProtocolException e) {
            discardViewForResnapshot(nowNanos);
            throw e;
        }
        if (stepRel != ManagedCursor.Relation.NEWER) {
            discardViewForResnapshot(nowNanos);
            throw new ManagedProtocolException(
                    ManagedProtocolException.Kind.CONFLICTING_HISTORY,
                    "watch event cursor did not strictly advance previous_cursor"
            );
        }
        if (!Objects.equals(previousCursor.databaseId(), cursor.databaseId())) {
            discardViewForResnapshot(nowNanos);
            return EventAction.RESNAPSHOT_REQUIRED;
        }

        if (currentCursor == null || resnapshotRequired) {
            discardViewForResnapshot(nowNanos);
            return EventAction.RESNAPSHOT_REQUIRED;
        }

        final ManagedCursor.Relation rel;
        try {
            rel = currentCursor.validateProgressionTo(cursor);
        } catch (ManagedProtocolException e) {
            discardViewForResnapshot(nowNanos);
            throw e;
        }
        if (rel == ManagedCursor.Relation.DUPLICATE) {
            DiscoverySnapshot baseline =
                    currentSnapshot != null ? currentSnapshot : lastCommittedSnapshot;
            if (baseline != null && !baseline.sameCanonicalTopology(snapshot)) {
                discardViewForResnapshot(nowNanos);
                throw new ManagedProtocolException(
                        ManagedProtocolException.Kind.CONFLICTING_HISTORY,
                        "conflicting watch projection payload for duplicate cursor index "
                                + Long.toUnsignedString(cursor.index())
                );
            }
            if (currentStreamId != null && !currentStreamId.equals(streamId)) {
                discardViewForResnapshot(nowNanos);
                return EventAction.RESNAPSHOT_REQUIRED;
            }
            if (currentStreamId == null) {
                currentStreamId = streamId;
            }
            commitObservedPins(cursor, snapshot);
            return EventAction.IGNORED_DUPLICATE;
        }

        if (currentStreamId != null && !currentStreamId.equals(streamId)) {
            discardViewForResnapshot(nowNanos);
            return EventAction.RESNAPSHOT_REQUIRED;
        }

        if (!Objects.equals(currentCursor.databaseId(), cursor.databaseId())) {
            discardViewForResnapshot(nowNanos);
            return EventAction.RESNAPSHOT_REQUIRED;
        }

        if (!currentCursor.equals(previousCursor)) {
            discardViewForResnapshot(nowNanos);
            return EventAction.RESNAPSHOT_REQUIRED;
        }

        commitObservedPins(cursor, snapshot);
        currentStreamId = streamId;
        currentCursor = cursor;
        currentSnapshot = snapshot;
        lastCommittedSnapshot = snapshot;
        lastActivityNanos = nowNanos;
        updateStaleDeadline(nowNanos);
        updatePlannedUpgradeState(snapshot, nowNanos);
        viewStale = false;
        pendingStaleOnDiscard = false;
        return EventAction.DELIVERED;
    }

    public void onResnapshotRequired() {
        discardViewForResnapshot();
    }

    /**
     * Resets stream continuity for a graceful server drain ({@code 1001 Going Away}) while
     * preserving the monotonic high-water cursor, current/last committed snapshot,
     * {@code resnapshotRequired}, {@code viewStale}, and pinned scope identities.
     */
    public void onGracefulReconnect() {
        this.currentStreamId = null;
    }

    public void onSnapshot(
            ManagedCursor cursor,
            DiscoverySnapshot snapshot,
            long nowNanos
    ) {
        validateCoherenceReadOnly(cursor, snapshot);
        if (currentCursor != null) {
            ManagedCursor.Relation rel = currentCursor.validateProgressionTo(cursor);
            if (rel == ManagedCursor.Relation.DUPLICATE
                    && lastCommittedSnapshot != null
                    && !lastCommittedSnapshot.sameCanonicalTopology(snapshot)) {
                discardViewForResnapshot(nowNanos);
                throw new ManagedProtocolException(
                        ManagedProtocolException.Kind.CONFLICTING_HISTORY,
                        "conflicting watch snapshot projection for duplicate cursor index "
                                + Long.toUnsignedString(cursor.index())
                );
            }
        }
        commitObservedPins(cursor, snapshot);
        this.currentCursor = cursor;
        this.currentSnapshot = snapshot;
        this.lastCommittedSnapshot = snapshot;
        this.currentStreamId = null;
        this.resnapshotRequired = false;
        this.lastActivityNanos = nowNanos;
        updateStaleDeadline(nowNanos);
        updatePlannedUpgradeState(snapshot, nowNanos);
        this.viewStale = false;
        this.pendingStaleOnDiscard = false;
    }

    public void prepareResume(ManagedCursor afterCursor, long nowNanos) {
        if (afterCursor == null) {
            throw new IllegalArgumentException("afterCursor cannot be null");
        }
        validateCursorScopeReadOnly(afterCursor);
        if (currentCursor != null) {
            ManagedCursor.Relation rel = currentCursor.validateProgressionTo(afterCursor);
            if (rel != ManagedCursor.Relation.DUPLICATE) {
                this.lastCommittedSnapshot = null;
            }
        }
        if (expectedAuthorityId == null && observedAuthorityId == null) {
            observedAuthorityId = afterCursor.authorityId();
        }
        this.currentCursor = afterCursor;
        this.currentSnapshot = null;
        this.currentStreamId = null;
        this.resnapshotRequired = false;
        this.lastActivityNanos = nowNanos;
        updateStaleDeadline(nowNanos);
        this.viewStale = false;
        this.pendingStaleOnDiscard = false;
    }

    public long silenceMillis(long nowNanos) {
        if (currentCursor == null) {
            return 0L;
        }
        long elapsed = nowNanos - lastActivityNanos;
        return elapsed <= 0L ? 0L : TimeUnit.NANOSECONDS.toMillis(elapsed);
    }

    public void validateResumeAttachSnapshot(
            ManagedCursor snapshotCursor,
            DiscoverySnapshot snapshot
    ) {
        validateCoherenceReadOnly(snapshotCursor, snapshot);
        if (currentCursor != null) {
            ManagedCursor.Relation rel = currentCursor.validateProgressionTo(snapshotCursor);
            if (rel == ManagedCursor.Relation.DUPLICATE
                    && lastCommittedSnapshot != null
                    && !lastCommittedSnapshot.sameCanonicalTopology(snapshot)) {
                discardViewForResnapshot();
                throw new ManagedProtocolException(
                        ManagedProtocolException.Kind.CONFLICTING_HISTORY,
                        "conflicting watch snapshot projection for duplicate cursor index "
                                + Long.toUnsignedString(snapshotCursor.index())
                );
            }
        }
        commitObservedPins(snapshotCursor, snapshot);
    }

    private void commitObservedPins(ManagedCursor cursor, DiscoverySnapshot snapshot) {
        if (expectedAuthorityId == null && observedAuthorityId == null) {
            observedAuthorityId = cursor.authorityId();
        }
        if (snapshot.primary().kind() == PrimaryProjection.Kind.ACTIVE) {
            ManagedBinding binding = snapshot.primary().binding();
            if (expectedCluster == null && observedCluster == null) {
                observedCluster = binding.scope().cluster();
            }
            String ns = binding.scope().storageNamespace();
            if (expectedStorageNamespace == null
                    && observedStorageNamespace == null
                    && !CoordinatorDiscoveryConfig.UNBOUND_STORAGE_NAMESPACE.equals(ns)) {
                observedStorageNamespace = ns;
            }
        }
    }

    private void discardViewForResnapshot() {
        this.currentSnapshot = null;
        this.currentStreamId = null;
        this.plannedUpgradeActive = false;
        this.resnapshotRequired = true;
        this.viewStale = true;
        this.staleDeadlineNanos = 0L;
    }

    private void updatePlannedUpgradeState(DiscoverySnapshot snapshot, long nowNanos) {
        if (snapshot.isPlannedUpgrade()) {
            if (!plannedUpgradeWindowActive) {
                plannedUpgradeWindowStartNanos = nowNanos;
                plannedUpgradeWindowActive = true;
            }
            plannedUpgradeActive = true;
        } else {
            plannedUpgradeActive = false;
            plannedUpgradeWindowActive = false;
            plannedUpgradeWindowStartNanos = 0L;
        }
    }

    private void discardViewForResnapshot(long nowNanos) {
        if (currentCursor != null
                && !resnapshotRequired
                && !viewStale
                && nowNanos - lastActivityNanos >= staleThresholdNanos) {
            this.pendingStaleOnDiscard = true;
        }
        discardViewForResnapshot();
    }

    private void updateStaleDeadline(long nowNanos) {
        long deadline = nowNanos + staleThresholdNanos;
        this.staleDeadlineNanos = deadline == 0L ? 1L : deadline;
    }

    private void validateCoherenceReadOnly(ManagedCursor cursor, DiscoverySnapshot snapshot) {
        if (cursor == null || snapshot == null) {
            throw new ManagedProtocolException(
                    ManagedProtocolException.Kind.INVALID_JSON,
                    "cursor and snapshot cannot be null"
            );
        }
        validateCursorScopeReadOnly(cursor);
        if (cursor.databaseId() == null && !snapshot.servers().isEmpty()) {
            throw new ManagedProtocolException(
                    ManagedProtocolException.Kind.DATABASE_MISMATCH,
                    "pre-bind cursor (database_id=null) cannot advertise discovery servers"
            );
        }
        PrimaryProjection primary = snapshot.primary();
        if (primary.kind() == PrimaryProjection.Kind.ACTIVE) {
            ManagedBinding binding = primary.binding();
            String effectiveAuth = expectedAuthorityId != null ? expectedAuthorityId : observedAuthorityId;
            if (effectiveAuth != null && !binding.scope().authorityId().equals(effectiveAuth)) {
                throw new ManagedProtocolException(
                        ManagedProtocolException.Kind.AUTHORITY_MISMATCH,
                        "binding authority_id does not match discovery authority"
                );
            }
            if (!binding.scope().authorityId().equals(cursor.authorityId())) {
                throw new ManagedProtocolException(
                        ManagedProtocolException.Kind.AUTHORITY_MISMATCH,
                        "binding authority_id does not match cursor authority_id"
                );
            }
            if (expectedCluster != null) {
                if (!binding.scope().cluster().equals(expectedCluster)) {
                    throw new ManagedProtocolException(
                            ManagedProtocolException.Kind.SCOPE_MISMATCH,
                            "binding cluster does not match discovery cluster"
                    );
                }
            } else if (observedCluster != null && !observedCluster.equals(binding.scope().cluster())) {
                throw new ManagedProtocolException(
                        ManagedProtocolException.Kind.SCOPE_MISMATCH,
                        "binding cluster drifted unexpectedly"
                );
            }
            String ns = binding.scope().storageNamespace();
            if (expectedStorageNamespace != null) {
                if (!expectedStorageNamespace.equals(ns)) {
                    throw new ManagedProtocolException(
                            ManagedProtocolException.Kind.SCOPE_MISMATCH,
                            "binding storage_namespace does not match discovery scope"
                    );
                }
            } else if (observedStorageNamespace != null && !observedStorageNamespace.equals(ns)) {
                throw new ManagedProtocolException(
                        ManagedProtocolException.Kind.SCOPE_MISMATCH,
                        "binding storage_namespace drifted unexpectedly"
                );
            }
            if (expectedDatabaseId != null && !expectedDatabaseId.equals(binding.databaseId())) {
                throw new ManagedProtocolException(
                        ManagedProtocolException.Kind.DATABASE_MISMATCH,
                        "binding database_id does not match expected database_id"
                );
            }
            if (cursor.databaseId() == null || !cursor.databaseId().equals(binding.databaseId())) {
                throw new ManagedProtocolException(
                        ManagedProtocolException.Kind.DATABASE_MISMATCH,
                        "cursor database_id does not match binding database_id"
                );
            }
        }
    }

    private void validateCursorScopeReadOnly(ManagedCursor cursor) {
        if (expectedAuthorityId != null) {
            if (!expectedAuthorityId.equals(cursor.authorityId())) {
                throw new ManagedProtocolException(
                        ManagedProtocolException.Kind.AUTHORITY_MISMATCH,
                        "cursor authority_id does not match configured authority"
                );
            }
        } else if (observedAuthorityId != null && !observedAuthorityId.equals(cursor.authorityId())) {
            throw new ManagedProtocolException(
                    ManagedProtocolException.Kind.AUTHORITY_MISMATCH,
                    "cursor authority_id drifted from pinned authority"
            );
        }
        if (expectedDatabaseId != null && cursor.databaseId() != null && !expectedDatabaseId.equals(cursor.databaseId())) {
            throw new ManagedProtocolException(
                    ManagedProtocolException.Kind.DATABASE_MISMATCH,
                    "cursor database_id does not match expected database_id"
            );
        }
    }

    public enum EventAction {
        DELIVERED,
        IGNORED_DUPLICATE,
        RESNAPSHOT_REQUIRED
    }
}
