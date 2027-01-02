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

/**
 * Seam 2 (Wave T): Unified managed QWP discovery client consuming coordinator linearizable lookup
 * and gap-free watch ({@code WSS /v1/discovery}, C3 / C5) for both write-primary routing
 * ({@code Sender}) and zone-aware replica read routing ({@code QwpQueryClient}).
 *
 * <p>Invariants (O-06 / D-33..D-36; Dynamic Topology Discovery):
 * <ul>
 *   <li>Opt-in via {@code wss::discovery=coord-1:9093,...;} (mutually exclusive with static
 *       {@code addr=}; plaintext {@code ws::}, {@code tls_verify=unsafe_off}, inline PEM secrets,
 *       and unknown/duplicate keys are rejected).</li>
 *   <li>Defaults to server-authenticated one-way TLS 1.3 so ad-hoc users and agents can connect
 *       without client certificates and rely on QuestDB's own ACL on data connections; supports
 *       optional mTLS when {@code discovery_tls_cert}/{@code discovery_tls_key} are provided.</li>
 *   <li>Write path ({@code Sender}): every new connection and reconnect MUST call
 *       {@link #lookupFresh(long)} and use {@link PrimaryProjection#binding()} — never route writes
 *       from a cached address when coordinator quorum is unavailable ({@code D-36}). Existing live
 *       write sockets stay open gated by {@code STATUS_DURABLE_ACK}.</li>
 *   <li>Read path ({@code QwpQueryClient}): selects endpoints from
 *       {@link DiscoverySnapshot#servers()} (pre-shuffled by the coordinator per response, carrying
 *       {@code role}, {@code zone}, {@code tlsIdentity}, and {@code readReady}); prefers replicas
 *       over primary for {@code target=any} within each zone tier; may retain the last valid
 *       snapshot during transient coordinator quorum loss.</li>
 *   <li>Watch events cancel stale in-flight write connects, update read candidate pools without
 *       disconnecting healthy matching sockets, and trigger resnapshot on gaps/overflow.</li>
 * </ul>
 */
public interface ManagedDiscoveryClient extends AutoCloseable {

    /**
     * Query-parameter capability token opting into {@code ReasonCode::PlannedUpgrade} on
     * {@code :9093} {@code WSS /v1/discovery?caps=planned_upgrade} ({@code U-20a}, {@code §8.3(2)}).
     */
    String CAP_PLANNED_UPGRADE = "planned_upgrade";
    String CONNECT_KEY = "discovery";
    String CONNECT_SCHEME = "wss";
    int MAX_DISCOVERY_REPLY_BYTES = 65_536;
    int MAX_DISCOVERY_SERVERS = 128;
    int MAX_DISCOVERY_TOPOLOGY_JSON_BYTES = 64_512;

    /**
     * Constructs a live TLS 1.3 {@link ManagedDiscoveryClient} (one-way TLS by default, or mTLS
     * when {@code discovery_tls_cert}/{@code discovery_tls_key} are configured) from a
     * {@code wss::discovery=...;} connect string.
     */
    static CoordinatorDiscoveryClient fromConfig(CharSequence connectString) {
        return CoordinatorDiscoveryClient.fromConnectString(connectString);
    }

    /**
     * Constructs a live TLS 1.3 {@link ManagedDiscoveryClient} from a {@code wss::discovery=...;}
     * connect string with optional pinned {@code storageNamespace} and {@code expectedDatabaseId}.
     */
    static CoordinatorDiscoveryClient fromConfig(
            CharSequence connectString,
            String storageNamespace,
            String expectedDatabaseId
    ) {
        return CoordinatorDiscoveryClient.fromConnectString(connectString, storageNamespace, expectedDatabaseId);
    }

    /**
     * Best-effort cancellation of any in-flight {@link #lookupFresh(long)} socket currently dialed
     * by {@code thread} without closing this client or affecting other threads' lookups or watches.
     */
    default void abortInFlightLookup(Thread thread) {
    }

    @Override
    void close();

    /**
     * Performs a fresh quorum-linearizable topology lookup bounded by {@code timeoutMs}.
     * NEVER falls back to a cached binding when quorum is unavailable.
     */
    LookupResult lookupFresh(long timeoutMs);

    /**
     * Returns the resolved {@code X-QuestDB-Identity} SAN for this discovery client,
     * or {@code null} in one-way TLS (open) mode.
     */
    default String resolvedIdentity() {
        return null;
    }

    /**
     * Attaches a gap-free revisioned watch starting from {@code afterCursor} (or a fresh
     * consistent snapshot when {@code afterCursor == null}).
     */
    WatchHandle watch(ManagedCursor afterCursor, WatchListener listener);

    /**
     * Attaches the same watch for a single connect, which usually ends sooner than a watch is of use:
     * it opens no connection in the first {@code attachDelayMillis}, it leaves a coordinator that does
     * not answer for the next one sooner, and closing it does not wait for a callback that runs.
     */
    default WatchHandle watch(ManagedCursor afterCursor, WatchListener listener, long attachDelayMillis) {
        return watch(afterCursor, listener);
    }

    final class LookupResult {
        private final ManagedCursor cursor;
        private final String errorCode;
        private final String failure;
        private final Throwable failureCause;
        private final boolean isQuorumUnavailable;
        private final Outcome outcome;
        private final String reason;
        private final DiscoverySnapshot snapshot;

        private LookupResult(
                Outcome outcome,
                DiscoverySnapshot snapshot,
                ManagedCursor cursor,
                String reason,
                String errorCode,
                boolean isQuorumUnavailable,
                String failure,
                Throwable failureCause
        ) {
            this.outcome = outcome;
            this.snapshot = snapshot;
            this.cursor = cursor;
            this.reason = reason;
            this.errorCode = errorCode;
            this.isQuorumUnavailable = isQuorumUnavailable;
            this.failure = failure;
            this.failureCause = failureCause;
        }

        public static LookupResult ok(DiscoverySnapshot snapshot, ManagedCursor cursor) {
            if (snapshot == null || cursor == null) {
                throw new IllegalArgumentException("Ok lookup requires non-null snapshot and cursor");
            }
            String primaryReason = snapshot.primary().isActive() ? "none" : snapshot.primary().reason();
            return new LookupResult(Outcome.OK, snapshot, cursor, primaryReason, null, false, null, null);
        }

        public static LookupResult refused(String errorCode) {
            return refused(errorCode, errorCode);
        }

        public static LookupResult refused(String errorCode, String reason) {
            return refused(errorCode, reason, null, null);
        }

        /**
         * @param failure what happened and at which coordinator, for error messages
         * @param cause   the error behind it, or {@code null} when the coordinator replied
         */
        public static LookupResult refused(String errorCode, String reason, String failure, Throwable cause) {
            String code = (errorCode == null || errorCode.isEmpty()) ? "not_authorized" : errorCode;
            return new LookupResult(
                    Outcome.REFUSED,
                    null,
                    null,
                    reason == null ? code : reason,
                    code,
                    false,
                    failure,
                    cause
            );
        }

        public static LookupResult unavailable(String reason) {
            boolean isQuorumUnavailable = reason == null || reason.isEmpty() || "authority_unavailable".equals(reason);
            return unavailable(reason, isQuorumUnavailable, null, null);
        }

        public static LookupResult unavailable(
                String reason,
                boolean isQuorumUnavailable,
                String failure,
                Throwable cause
        ) {
            return new LookupResult(
                    Outcome.UNAVAILABLE,
                    null,
                    null,
                    (reason == null || reason.isEmpty()) ? "authority_unavailable" : reason,
                    "authority_unavailable",
                    isQuorumUnavailable,
                    failure,
                    cause
            );
        }

        public ManagedBinding binding() {
            return snapshot == null ? null : snapshot.activeBinding();
        }

        public ManagedCursor cursor() {
            return cursor;
        }

        /**
         * Leaves out {@link #failure()} and {@link #failureCause()}, which describe one attempt.
         */
        @Override
        public boolean equals(Object o) {
            if (this == o) {
                return true;
            }
            if (!(o instanceof LookupResult)) {
                return false;
            }
            LookupResult that = (LookupResult) o;
            return outcome == that.outcome
                    && isQuorumUnavailable == that.isQuorumUnavailable
                    && Objects.equals(snapshot, that.snapshot)
                    && Objects.equals(cursor, that.cursor)
                    && Objects.equals(reason, that.reason)
                    && Objects.equals(errorCode, that.errorCode);
        }

        public String errorCode() {
            return errorCode;
        }

        public String failure() {
            return failure;
        }

        public Throwable failureCause() {
            return failureCause;
        }

        @Override
        public int hashCode() {
            return Objects.hash(outcome, snapshot, cursor, reason, errorCode, Boolean.valueOf(isQuorumUnavailable));
        }

        public boolean isActive() {
            return isActivePrimary();
        }

        public boolean isActivePrimary() {
            return outcome == Outcome.OK && snapshot.primary().isActive();
        }

        public boolean isNoActive() {
            return outcome == Outcome.OK && snapshot.primary().kind() == PrimaryProjection.Kind.NO_ACTIVE;
        }

        public boolean isPlannedUpgrade() {
            return isNoActive() && snapshot.isPlannedUpgrade();
        }

        public boolean isOk() {
            return outcome == Outcome.OK;
        }

        public boolean isQuorumUnavailable() {
            return isQuorumUnavailable;
        }

        public boolean isRefused() {
            return outcome == Outcome.REFUSED;
        }

        public boolean isUnavailable() {
            return outcome == Outcome.UNAVAILABLE;
        }

        public Outcome outcome() {
            return outcome;
        }

        public PrimaryProjection primary() {
            return snapshot == null ? null : snapshot.primary();
        }

        public String reason() {
            return reason;
        }

        public DiscoverySnapshot snapshot() {
            return snapshot;
        }

        @Override
        public String toString() {
            return "LookupResult{outcome=" + outcome
                    + ", cursor=" + cursor
                    + ", snapshot=" + snapshot
                    + ", reason='" + reason
                    + "', errorCode='" + errorCode
                    + "', failure='" + failure + "'}";
        }

        public enum Outcome {
            OK,
            REFUSED,
            UNAVAILABLE
        }
    }

    interface WatchHandle extends AutoCloseable {
        @Override
        void close();

        /**
         * Diagnostic flag indicating whether the watch stream has been silent for at least the
         * configured stale threshold (default 30 seconds, unaffected by WS Ping/Pong frames).
         */
        default boolean isViewStale() {
            return false;
        }
    }

    interface WatchListener {
        /**
         * Called when a committed discovery snapshot or event projection is delivered.
         */
        void onProjection(ManagedCursor cursor, DiscoverySnapshot snapshot);

        /**
         * Called when the watch stream experiences a gap, overflow, server restart
         * ({@code stream_id} change), or broken predecessor chain requiring a full resnapshot.
         */
        void onResnapshotRequired(String reason);

        /**
         * Optional diagnostic hook fired when the stream has received no committed discovery
         * events for the configured silence threshold (default 30 seconds).
         */
        default void onViewStale(long silenceMillis) {
        }
    }
}
