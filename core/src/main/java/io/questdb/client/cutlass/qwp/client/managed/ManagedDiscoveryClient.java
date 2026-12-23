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
 * Seam 2 (Q1 Client): Managed QWP discovery client consuming coordinator mTLS WebSocket
 * linearizable lookup and gap-free watch (C3 / C5).
 *
 * <p>Invariants (O-06 / D-33..D-36):
 * <ul>
 *   <li>Every new connection and reconnect MUST call {@link #lookupFresh(long)} — never route
 *       from a cached address when coordinator quorum is unavailable.</li>
 *   <li>Existing working connections need not close solely on discovery loss;
 *       {@code STATUS_DURABLE_ACK} backpressure governs retention and pruning.</li>
 *   <li>Watch events cancel stale in-flight connects and trigger resnapshot on gaps/overflow,
 *       never acting as a freshness certificate by themselves. A sender watches only while it
 *       connects, and connects without a watch when it cannot get one.</li>
 * </ul>
 */
public interface ManagedDiscoveryClient extends AutoCloseable {

    /**
     * Constructs a live TLS 1.3 mTLS {@link ManagedDiscoveryClient} solely from a symmetric
     * {@code wss::} discovery connect string (matching {@code managed_types::DiscoveryConnectConfig}).
     * Extracts {@code X-QuestDB-Identity} automatically from a single-SAN leaf certificate when
     * {@code identity} is omitted, and fails closed on invalid syntax, 0 SANs, &gt; 1 SANs without
     * explicit {@code identity}, or mismatched explicit {@code identity}.
     */
    static CoordinatorDiscoveryClient fromConfig(CharSequence connectString) {
        return CoordinatorDiscoveryClient.fromConnectString(connectString);
    }

    /**
     * Constructs a live TLS 1.3 mTLS {@link ManagedDiscoveryClient} from a symmetric {@code wss::}
     * discovery connect string with optional pinned {@code storageNamespace} and
     * {@code expectedDatabaseId}.
     */
    static CoordinatorDiscoveryClient fromConfig(
            CharSequence connectString,
            String storageNamespace,
            String expectedDatabaseId
    ) {
        return CoordinatorDiscoveryClient.fromConnectString(connectString, storageNamespace, expectedDatabaseId);
    }

    @Override
    void close();

    /**
     * Performs a fresh quorum-linearizable primary lookup bounded by {@code timeoutMs}.
     * NEVER falls back to a cached binding when quorum is unavailable.
     */
    LookupResult lookupFresh(long timeoutMs);

    /**
     * Returns the resolved {@code X-QuestDB-Identity} SAN for this discovery client,
     * or {@code null} when not backed by a client certificate identity.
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
     * Attaches the same watch for a single connect, which usually ends sooner than a watch is of use: it opens no
     * connection in the first {@code attachDelayMillis}, it leaves a coordinator that does not answer for the next
     * one sooner, and closing it does not wait for a callback that runs. A client that does not override this method
     * attaches at once.
     */
    default WatchHandle watch(ManagedCursor afterCursor, WatchListener listener, long attachDelayMillis) {
        return watch(afterCursor, listener);
    }

    final class LookupResult {
        private final ManagedBinding binding;
        private final ManagedCursor cursor;
        private final String errorCode;
        private final String failure;
        private final Throwable failureCause;
        private final boolean isQuorumUnavailable;
        private final Outcome outcome;
        private final String reason;

        private LookupResult(
                Outcome outcome,
                ManagedBinding binding,
                ManagedCursor cursor,
                String reason,
                String errorCode,
                boolean isQuorumUnavailable,
                String failure,
                Throwable failureCause
        ) {
            this.outcome = outcome;
            this.binding = binding;
            this.cursor = cursor;
            this.reason = reason;
            this.errorCode = errorCode;
            this.isQuorumUnavailable = isQuorumUnavailable;
            this.failure = failure;
            this.failureCause = failureCause;
        }

        public static LookupResult active(ManagedBinding binding, ManagedCursor cursor) {
            if (binding == null || cursor == null) {
                throw new IllegalArgumentException("Active lookup requires non-null binding and cursor");
            }
            return new LookupResult(Outcome.ACTIVE, binding, cursor, "none", null, false, null, null);
        }

        public static LookupResult noActive(String reason, ManagedCursor cursor) {
            if (cursor == null) {
                throw new IllegalArgumentException("NoActive lookup requires non-null cursor");
            }
            return new LookupResult(Outcome.NO_ACTIVE, null, cursor, reason == null ? "none" : reason, null, false, null, null);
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
            return new LookupResult(Outcome.REFUSED, null, null, reason == null ? code : reason, code, false, failure, cause);
        }

        /**
         * An answer without further detail: {@code authority_unavailable} is what a coordinator replies when it
         * cannot name the primary, see {@link #isQuorumUnavailable()}.
         */
        public static LookupResult unavailable(String reason) {
            boolean isQuorumUnavailable = reason == null || reason.isEmpty() || "authority_unavailable".equals(reason);
            return unavailable(reason, isQuorumUnavailable, null, null);
        }

        /**
         * @param isQuorumUnavailable see {@link #isQuorumUnavailable()}
         * @param failure             what happened and at which coordinators, for error messages
         * @param cause               the first error behind it, or {@code null} when there was none
         */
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
            return binding;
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
                    && Objects.equals(binding, that.binding)
                    && Objects.equals(cursor, that.cursor)
                    && Objects.equals(reason, that.reason)
                    && Objects.equals(errorCode, that.errorCode);
        }

        public String errorCode() {
            return errorCode;
        }

        /**
         * What happened and at which coordinators, or {@code null} when not known.
         */
        public String failure() {
            return failure;
        }

        /**
         * The error behind {@link #failure()}, or {@code null} when there was none, for example because the
         * coordinator replied. When several coordinators failed, the first error, with the others suppressed on it.
         */
        public Throwable failureCause() {
            return failureCause;
        }

        @Override
        public int hashCode() {
            return Objects.hash(outcome, binding, cursor, reason, errorCode, isQuorumUnavailable);
        }

        public boolean isActive() {
            return outcome == Outcome.ACTIVE;
        }

        public boolean isNoActive() {
            return outcome == Outcome.NO_ACTIVE;
        }

        /**
         * Whether every listed coordinator replied {@code authority_unavailable}, as opposed to the client getting no
         * usable answer from at least one. A coordinator without a quorum replies that, but so does a healthy follower.
         */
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

        public String reason() {
            return reason;
        }

        @Override
        public String toString() {
            return "LookupResult{outcome=" + outcome
                    + ", cursor=" + cursor
                    + ", binding=" + binding
                    + ", reason='" + reason
                    + "', errorCode='" + errorCode
                    + "', failure='" + failure + "'}";
        }

        public enum Outcome {
            ACTIVE,
            NO_ACTIVE,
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
        void onProjection(ManagedCursor cursor, WatchProjection projection);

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

    final class WatchProjection {
        private final ManagedBinding binding;
        private final Kind kind;
        private final String reason;

        private WatchProjection(Kind kind, ManagedBinding binding, String reason) {
            this.kind = kind;
            this.binding = binding;
            this.reason = reason;
        }

        public static WatchProjection active(ManagedBinding binding) {
            if (binding == null) {
                throw new IllegalArgumentException("Active projection requires non-null binding");
            }
            return new WatchProjection(Kind.ACTIVE, binding, "none");
        }

        public static WatchProjection bindingRefused(String reason) {
            return new WatchProjection(Kind.BINDING_REFUSED, null, reason == null ? "binding_unverified" : reason);
        }

        public static WatchProjection noActive(String reason) {
            return new WatchProjection(Kind.NO_ACTIVE, null, reason == null ? "none" : reason);
        }

        public ManagedBinding binding() {
            return binding;
        }

        @Override
        public boolean equals(Object o) {
            if (this == o) {
                return true;
            }
            if (!(o instanceof WatchProjection)) {
                return false;
            }
            WatchProjection that = (WatchProjection) o;
            return kind == that.kind
                    && Objects.equals(binding, that.binding)
                    && Objects.equals(reason, that.reason);
        }

        @Override
        public int hashCode() {
            return Objects.hash(kind, binding, reason);
        }

        public Kind kind() {
            return kind;
        }

        public String reason() {
            return reason;
        }

        @Override
        public String toString() {
            return "WatchProjection{kind=" + kind + ", binding=" + binding + ", reason='" + reason + "'}";
        }

        public enum Kind {
            ACTIVE,
            BINDING_REFUSED,
            NO_ACTIVE
        }
    }
}
