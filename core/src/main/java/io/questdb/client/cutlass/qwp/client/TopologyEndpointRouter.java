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

import io.questdb.client.cutlass.qwp.client.QwpHostHealthTracker.HostState;
import io.questdb.client.cutlass.qwp.client.QwpHostHealthTracker.ZoneTier;
import io.questdb.client.cutlass.qwp.client.managed.DiscoveryServer;
import io.questdb.client.cutlass.qwp.client.managed.DiscoveryServerRole;
import io.questdb.client.cutlass.qwp.client.managed.DiscoverySnapshot;
import io.questdb.client.cutlass.qwp.client.managed.ManagedCursor;
import io.questdb.client.cutlass.qwp.client.managed.ManagedProtocolException;

import java.util.ArrayList;
import java.util.Collections;
import java.util.Comparator;
import java.util.HashMap;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.concurrent.ThreadLocalRandom;

/**
 * Dynamic topology endpoint router for {@link QwpQueryClient}
 * ({@code docs/qwp-topology-discovery-design.md} §7.3).
 *
 * <p>Backed by the latest committed {@link DiscoverySnapshot} from {@code lookupFresh()} and
 * {@code watch()}. Local health state is keyed by {@code (nodeId, generation, endpointRevision)}
 * so observations survive topology refreshes for unchanged servers while pruned automatically when
 * servers leave the cluster.
 *
 * <p>Ranking lattice (lexicographic):
 * <ol>
 *   <li>Penalty class: non-penalized ({@code HEALTHY}, {@code UNKNOWN}) ahead of penalized
 *       ({@code TRANSIENT_REJECT > TRANSPORT_ERROR > TOPOLOGY_REJECT})</li>
 *   <li>Coordinator {@code readReady} ({@code true > false}) within non-penalized servers so a
 *       {@code read_ready=false} server never outranks a {@code read_ready=true} peer</li>
 *   <li>Local observed {@link HostState} ({@code HEALTHY > UNKNOWN} within non-penalized;
 *       {@code TRANSIENT_REJECT > TRANSPORT_ERROR > TOPOLOGY_REJECT} within penalized)</li>
 *   <li>{@link ZoneTier} relative to client {@code zone=} ({@code SAME > UNKNOWN > OTHER}; collapsed to {@code SAME}
 *       when {@code zone} is unset, or when {@code target=primary} and {@code zone_policy=prefer})</li>
 *   <li>Role preference for {@code target=any}: {@code REPLICA > PRIMARY}</li>
 *   <li>Per-worker randomized order (independent permutation per router so pooled workers sharing
 *       one coordinator watch frame distribute across replicas rather than piling onto index 0)</li>
 * </ol>
 */
public final class TopologyEndpointRouter {

    public static final String ZONE_POLICY_PREFER = "prefer";
    public static final String ZONE_POLICY_STRICT = "strict";

    private final String clientZone; // nullable
    private final Map<ServerKey, ServerHealth> healthByKey = new HashMap<ServerKey, ServerHealth>();
    private final Object lock = new Object();
    private final Comparator<RankedEntry> rankComparator = new Comparator<RankedEntry>() {
        @Override
        public int compare(RankedEntry a, RankedEntry b) {
            return compareEntriesLocked(a, b);
        }
    };
    private final boolean strictZonePolicy;
    private final String target;
    private final Random workerRandom;
    private ManagedCursor currentCursor;
    private List<RankedEntry> currentEntries = new ArrayList<RankedEntry>();
    private DiscoverySnapshot currentSnapshot;
    private boolean entriesSorted = true;
    private Map<ServerKey, RankedEntry> entryByKey = new HashMap<ServerKey, RankedEntry>();
    private int nextPickIndex;
    private long successEpoch;

    public TopologyEndpointRouter(String target, String clientZone, String zonePolicy) {
        this(target, clientZone, zonePolicy, ThreadLocalRandom.current().nextLong());
    }

    public TopologyEndpointRouter(String target, String clientZone, String zonePolicy, long workerShuffleSeed) {
        this.target = target == null ? QwpQueryClient.TARGET_ANY : target;
        if (clientZone != null) {
            String trimmed = clientZone.trim();
            this.clientZone = trimmed.isEmpty() ? null : trimmed;
        } else {
            this.clientZone = null;
        }
        this.strictZonePolicy = ZONE_POLICY_STRICT.equals(zonePolicy);
        if (this.strictZonePolicy && this.clientZone == null) {
            throw new IllegalArgumentException("zone_policy=strict requires zone to be configured");
        }
        this.workerRandom = new Random(workerShuffleSeed);
    }

    /**
     * Resets attempted flags for a new connect/failover round. When {@code forgetClassifications}
     * is true, preserves only the most-recently-successful {@code (HEALTHY, readReady=true, SAME)}
     * server and resets all other health states to {@code UNKNOWN}.
     */
    public void beginRound(boolean forgetClassifications) {
        synchronized (lock) {
            for (int i = 0, n = currentEntries.size(); i < n; i++) {
                currentEntries.get(i).attempted = false;
            }
            nextPickIndex = 0;
            if (!forgetClassifications) {
                entriesSorted = false;
                return;
            }
            ServerKey stickyKey = null;
            long bestEpoch = -1L;
            for (int i = 0, n = currentEntries.size(); i < n; i++) {
                RankedEntry entry = currentEntries.get(i);
                if (!entry.server.readReady()) {
                    continue;
                }
                ServerHealth health = entry.health;
                if (health.state == HostState.HEALTHY
                        && effectiveZoneTier(entry.server, health) == ZoneTier.SAME
                        && health.lastSuccessEpoch > bestEpoch) {
                    bestEpoch = health.lastSuccessEpoch;
                    stickyKey = entry.key;
                }
            }
            for (Map.Entry<ServerKey, ServerHealth> e : healthByKey.entrySet()) {
                if (!e.getKey().equals(stickyKey)) {
                    e.getValue().state = HostState.UNKNOWN;
                }
            }
            entriesSorted = false;
        }
    }

    public ManagedCursor currentCursor() {
        synchronized (lock) {
            return currentCursor;
        }
    }

    public DiscoverySnapshot currentSnapshot() {
        synchronized (lock) {
            return currentSnapshot;
        }
    }

    CursorSnapshot currentCursorAndSnapshot() {
        synchronized (lock) {
            return currentCursor != null && currentSnapshot != null
                    ? new CursorSnapshot(currentCursor, currentSnapshot)
                    : null;
        }
    }

    EligibilitySnapshot summarizeEligibilityWithSnapshot() {
        synchronized (lock) {
            return new EligibilitySnapshot(summarizeEligibilityLocked(), currentCursor, currentSnapshot);
        }
    }

    int countEligibleInSnapshot(DiscoverySnapshot snapshot) {
        if (snapshot == null) {
            return 0;
        }
        synchronized (lock) {
            int eligible = 0;
            List<DiscoveryServer> servers = snapshot.servers();
            for (int i = 0, n = servers.size(); i < n; i++) {
                DiscoveryServer s = servers.get(i);
                if (matchesTargetRole(s.role())) {
                    if (!strictZonePolicy) {
                        eligible++;
                    } else {
                        ServerHealth h = healthByKey.get(ServerKey.of(s));
                        if (isStrictSameZone(s, h)) {
                            eligible++;
                        }
                    }
                }
            }
            return eligible;
        }
    }

    static final class CursorSnapshot {
        final ManagedCursor cursor;
        final DiscoverySnapshot snapshot;

        CursorSnapshot(ManagedCursor cursor, DiscoverySnapshot snapshot) {
            this.cursor = cursor;
            this.snapshot = snapshot;
        }
    }

    static final class EligibilitySnapshot {
        final EligibilitySummary summary;
        final ManagedCursor cursor;
        final DiscoverySnapshot snapshot;

        EligibilitySnapshot(EligibilitySummary summary, ManagedCursor cursor, DiscoverySnapshot snapshot) {
            this.summary = summary;
            this.cursor = cursor;
            this.snapshot = snapshot;
        }
    }

    public boolean hasSnapshot() {
        synchronized (lock) {
            return currentSnapshot != null;
        }
    }

    /**
     * Checks whether {@code connectedServer} is still valid in the latest topology snapshot:
     * still present with identical {@code (nodeId, generation, endpointRevision, qwpOrigin, tlsIdentity)},
     * still matches {@code target}, still satisfies {@code zone_policy=strict} when enabled, and:
     * <ul>
     *   <li>If {@code connectedServer} was {@code readReady == true} when connected, it must still be
     *       {@code readReady == true} (invalidating immediately on {@code read_ready: true -> false}).</li>
     *   <li>If {@code connectedServer} was a {@code readReady == false} fallback connection, it stays
     *       valid while no non-penalized eligible {@code readReady == true} server is available (avoiding
     *       immediate disconnect/reconnect thrashing), and invalidates once a ready peer becomes available.</li>
     * </ul>
     */
    public boolean isConnectedServerStillValid(DiscoveryServer connectedServer) {
        if (connectedServer == null) {
            return false;
        }
        synchronized (lock) {
            if (currentSnapshot == null) {
                return true;
            }
            for (int i = 0, n = currentEntries.size(); i < n; i++) {
                RankedEntry entry = currentEntries.get(i);
                DiscoveryServer s = entry.server;
                if (s.nodeId().equals(connectedServer.nodeId()) && s.generation() == connectedServer.generation()) {
                    if (s.endpointRevision() != connectedServer.endpointRevision()
                            || !s.qwpOrigin().equals(connectedServer.qwpOrigin())
                            || !s.tlsIdentity().equals(connectedServer.tlsIdentity())) {
                        return false;
                    }
                    if (!matchesTargetRole(s.role())) {
                        return false;
                    }
                    if (strictZonePolicy && !isStrictSameZone(s, entry.health)) {
                        return false;
                    }
                    if (s.readReady()) {
                        return true;
                    }
                    // Current server is read_ready=false:
                    // If it was read_ready=true at connect time, shift traffic off it immediately.
                    if (connectedServer.readReady()) {
                        return false;
                    }
                    // Connected on a read_ready=false fallback server: stay connected unless a
                    // non-penalized eligible read_ready=true server is now available.
                    return !hasNonPenalizedEligibleReadyServerLocked();
                }
            }
            return false;
        }
    }

    /**
     * Picks the highest-priority eligible server not yet attempted in the current round, or
     * {@code null} when the round is exhausted or no eligible server exists.
     */
    public DiscoveryServer pickNext() {
        synchronized (lock) {
            int n = currentEntries.size();
            if (n == 0) {
                return null;
            }
            if (!entriesSorted) {
                Collections.sort(currentEntries, rankComparator);
                entriesSorted = true;
                nextPickIndex = 0;
            }
            while (nextPickIndex < n) {
                RankedEntry entry = currentEntries.get(nextPickIndex);
                if (entry.attempted || !isEligibleLocked(entry)) {
                    nextPickIndex++;
                    continue;
                }
                return entry.server;
            }
            return null;
        }
    }

    public void recordMidStreamFailure(DiscoveryServer server) {
        if (server == null) {
            return;
        }
        synchronized (lock) {
            ServerHealth h = findHealthLocked(server);
            if (h != null && h.state == HostState.HEALTHY) {
                h.state = HostState.TRANSPORT_ERROR;
                entriesSorted = false;
                nextPickIndex = 0;
            }
        }
    }

    public void recordObservedZone(DiscoveryServer server, String zoneId) {
        if (server == null || zoneId == null) {
            return;
        }
        String trimmed = zoneId.trim();
        if (trimmed.isEmpty()) {
            return;
        }
        synchronized (lock) {
            RankedEntry entry = findEntryLocked(server);
            ServerHealth h = entry != null ? entry.health : getOrCreateHealthLocked(server);
            boolean zoneChanged = !trimmed.equalsIgnoreCase(h.observedZone);
            h.observedZone = trimmed;
            // observedZone only influences ranking when coordinator left server.zone() unset;
            // skip invalidating sort order if zone is unchanged, coordinator zone dominates, or
            // the entry has already been attempted in the current connect round.
            if (zoneChanged && server.zone() == null && (entry == null || !entry.attempted)) {
                entriesSorted = false;
                nextPickIndex = 0;
            }
        }
    }

    public void recordRoleReject(DiscoveryServer server, boolean isTransient) {
        if (server == null) {
            return;
        }
        synchronized (lock) {
            RankedEntry entry = findEntryLocked(server);
            ServerHealth h = entry != null ? entry.health : getOrCreateHealthLocked(server);
            h.state = isTransient ? HostState.TRANSIENT_REJECT : HostState.TOPOLOGY_REJECT;
            if (entry != null) {
                entry.attempted = true;
            }
        }
    }

    public void recordSuccess(DiscoveryServer server) {
        if (server == null) {
            return;
        }
        synchronized (lock) {
            RankedEntry entry = findEntryLocked(server);
            ServerHealth h = entry != null ? entry.health : getOrCreateHealthLocked(server);
            h.state = HostState.HEALTHY;
            h.lastSuccessEpoch = ++successEpoch;
            if (entry != null) {
                entry.attempted = true;
            }
        }
    }

    public void recordTransportError(DiscoveryServer server) {
        if (server == null) {
            return;
        }
        synchronized (lock) {
            RankedEntry entry = findEntryLocked(server);
            ServerHealth h = entry != null ? entry.health : getOrCreateHealthLocked(server);
            h.state = HostState.TRANSPORT_ERROR;
            if (entry != null) {
                entry.attempted = true;
            }
        }
    }

    public void reseedWorkerRandomForTest(long seed) {
        synchronized (lock) {
            workerRandom.setSeed(seed);
            if (currentSnapshot != null) {
                rebuildEntriesLocked(currentSnapshot);
            }
        }
    }

    /**
     * Counts how many servers in the current snapshot satisfy both {@code target} and
     * {@code zone_policy}.
     */
    public EligibilitySummary summarizeEligibility() {
        synchronized (lock) {
            return summarizeEligibilityLocked();
        }
    }

    private EligibilitySummary summarizeEligibilityLocked() {
        if (currentSnapshot == null) {
            return new EligibilitySummary(0, 0, 0);
        }
        int total = currentEntries.size();
        int targetMatched = 0;
        int eligible = 0;
        for (int i = 0; i < total; i++) {
            RankedEntry entry = currentEntries.get(i);
            if (matchesTargetRole(entry.server.role())) {
                targetMatched++;
                if (!strictZonePolicy || isStrictSameZone(entry.server, entry.health)) {
                    eligible++;
                }
            }
        }
        return new EligibilitySummary(total, targetMatched, eligible);
    }

    /**
     * Updates the router's topology snapshot if {@code cursor} is strictly newer than the
     * currently installed cursor. Enforces Raft committed-history integrity: throws
     * {@link ManagedProtocolException} on conflicting canonical topology at a duplicate cursor
     * ({@code CONFLICTING_HISTORY}) or on a lower-index cursor from a forked Raft term/leader,
     * while returning {@code false} for benign duplicate or valid historical-prefix cursors.
     *
     * @return {@code true} if the snapshot was installed or updated; {@code false} if duplicate or superseded
     */
    public boolean updateTopology(ManagedCursor cursor, DiscoverySnapshot snapshot) {
        return updateTopologyWithOutcome(cursor, snapshot) == UpdateOutcome.UPDATED;
    }

    UpdateOutcome updateTopologyWithOutcome(ManagedCursor cursor, DiscoverySnapshot snapshot) {
        if (cursor == null || snapshot == null) {
            throw new IllegalArgumentException("cursor and snapshot cannot be null");
        }
        synchronized (lock) {
            if (currentCursor != null) {
                try {
                    ManagedCursor.Relation rel = currentCursor.validateProgressionTo(cursor);
                    if (rel == ManagedCursor.Relation.DUPLICATE) {
                        if (currentSnapshot != null && !currentSnapshot.sameCanonicalTopology(snapshot)) {
                            throw new ManagedProtocolException(
                                    ManagedProtocolException.Kind.CONFLICTING_HISTORY,
                                    "conflicting discovery topology at duplicate cursor index "
                                            + Long.toUnsignedString(cursor.index())
                            );
                        }
                        return UpdateOutcome.DUPLICATE;
                    }
                } catch (ManagedProtocolException e) {
                    if (e.getKind() == ManagedProtocolException.Kind.INDEX_REGRESSION
                            || (e.getKind() == ManagedProtocolException.Kind.DATABASE_REGRESSION
                            && cursor.databaseId() == null
                            && Long.compareUnsigned(cursor.index(), currentCursor.index()) < 0)) {
                        // Verify historical prefix consistency (term/leader/authority must legally
                        // precede currentCursor; otherwise propagate the Raft history fork error).
                        verifyHistoricalPrefix(cursor, currentCursor);
                        return UpdateOutcome.STALE_IGNORED;
                    }
                    throw e;
                }
            }
            currentCursor = cursor;
            currentSnapshot = snapshot;
            rebuildEntriesLocked(snapshot);
            return UpdateOutcome.UPDATED;
        }
    }

    private static boolean isPenalized(HostState state) {
        return state != HostState.HEALTHY && state != HostState.UNKNOWN;
    }

    private static int stateRank(HostState state) {
        switch (state) {
            case HEALTHY:
                return 0;
            case UNKNOWN:
                return 1;
            case TRANSIENT_REJECT:
                return 2;
            case TRANSPORT_ERROR:
                return 3;
            case TOPOLOGY_REJECT:
            default:
                return 4;
        }
    }

    private static void verifyHistoricalPrefix(ManagedCursor older, ManagedCursor newer) {
        ManagedCursor.Relation rel = older.validateProgressionTo(newer);
        if (rel != ManagedCursor.Relation.NEWER) {
            throw new ManagedProtocolException(
                    ManagedProtocolException.Kind.CONFLICTING_HISTORY,
                    "stale cursor does not form a valid historical prefix of current cursor"
            );
        }
    }

    private static int zoneRank(ZoneTier tier) {
        switch (tier) {
            case SAME:
                return 0;
            case UNKNOWN:
                return 1;
            case OTHER:
            default:
                return 2;
        }
    }

    private int compareEntriesLocked(RankedEntry a, RankedEntry b) {
        HostState stA = a.health.state;
        HostState stB = b.health.state;
        int penA = isPenalized(stA) ? 1 : 0;
        int penB = isPenalized(stB) ? 1 : 0;
        if (penA != penB) {
            return penA < penB ? -1 : 1;
        }
        int readyA = a.server.readReady() ? 0 : 1;
        int readyB = b.server.readReady() ? 0 : 1;
        if (penA == 0) {
            // Non-penalized servers: readReady=true strictly outranks readReady=false, then HEALTHY > UNKNOWN.
            if (readyA != readyB) {
                return readyA < readyB ? -1 : 1;
            }
            int sA = stateRank(stA);
            int sB = stateRank(stB);
            if (sA != sB) {
                return sA < sB ? -1 : 1;
            }
        } else {
            // Penalized servers: TRANSIENT_REJECT > TRANSPORT_ERROR > TOPOLOGY_REJECT, then readReady.
            int sA = stateRank(stA);
            int sB = stateRank(stB);
            if (sA != sB) {
                return sA < sB ? -1 : 1;
            }
            if (readyA != readyB) {
                return readyA < readyB ? -1 : 1;
            }
        }
        int zA = zoneRank(effectiveZoneTier(a.server, a.health));
        int zB = zoneRank(effectiveZoneTier(b.server, b.health));
        if (zA != zB) {
            return zA < zB ? -1 : 1;
        }
        int roleA = roleRank(a.server.role());
        int roleB = roleRank(b.server.role());
        if (roleA != roleB) {
            return roleA < roleB ? -1 : 1;
        }
        return Integer.compare(a.workerOrder, b.workerOrder);
    }

    private ZoneTier effectiveZoneTier(DiscoveryServer server, ServerHealth health) {
        if (clientZone == null) {
            return ZoneTier.SAME;
        }
        if (!strictZonePolicy && QwpQueryClient.TARGET_PRIMARY.equals(target)) {
            return ZoneTier.SAME;
        }
        String effectiveZone = server.zone() != null
                ? server.zone()
                : (health != null ? health.observedZone : null);
        if (effectiveZone == null) {
            return ZoneTier.UNKNOWN;
        }
        return effectiveZone.equalsIgnoreCase(clientZone) ? ZoneTier.SAME : ZoneTier.OTHER;
    }

    private RankedEntry findEntryLocked(DiscoveryServer server) {
        for (int i = 0, n = currentEntries.size(); i < n; i++) {
            RankedEntry e = currentEntries.get(i);
            DiscoveryServer s = e.server;
            if (s == server || (s.generation() == server.generation()
                    && s.endpointRevision() == server.endpointRevision()
                    && s.nodeId().equals(server.nodeId()))) {
                return e;
            }
        }
        return null;
    }

    private ServerHealth findHealthLocked(DiscoveryServer server) {
        RankedEntry entry = findEntryLocked(server);
        if (entry != null) {
            return entry.health;
        }
        return healthByKey.get(ServerKey.of(server));
    }

    private ServerHealth getOrCreateHealthLocked(DiscoveryServer server) {
        RankedEntry entry = findEntryLocked(server);
        if (entry != null) {
            return entry.health;
        }
        ServerKey key = ServerKey.of(server);
        ServerHealth h = healthByKey.get(key);
        if (h == null) {
            h = new ServerHealth();
            healthByKey.put(key, h);
        }
        return h;
    }

    private boolean hasNonPenalizedEligibleReadyServerLocked() {
        for (int i = 0, n = currentEntries.size(); i < n; i++) {
            RankedEntry entry = currentEntries.get(i);
            if (entry.server.readReady()
                    && !isPenalized(entry.health.state)
                    && isEligibleLocked(entry)) {
                return true;
            }
        }
        return false;
    }

    private boolean isEligibleLocked(RankedEntry entry) {
        if (!matchesTargetRole(entry.server.role())) {
            return false;
        }
        return !strictZonePolicy || isStrictSameZone(entry.server, entry.health);
    }

    private boolean isStrictSameZone(DiscoveryServer server, ServerHealth health) {
        if (clientZone == null) {
            return false;
        }
        String effectiveZone = server.zone() != null
                ? server.zone()
                : (health != null ? health.observedZone : null);
        return effectiveZone != null && effectiveZone.equalsIgnoreCase(clientZone);
    }

    private boolean matchesTargetRole(DiscoveryServerRole role) {
        if (QwpQueryClient.TARGET_PRIMARY.equals(target)) {
            return role == DiscoveryServerRole.PRIMARY;
        }
        if (QwpQueryClient.TARGET_REPLICA.equals(target)) {
            return role == DiscoveryServerRole.REPLICA;
        }
        return true;
    }

    private void rebuildEntriesLocked(DiscoverySnapshot snapshot) {
        List<DiscoveryServer> servers = snapshot.servers();
        int n = servers.size();
        int[] permutation = new int[n];
        for (int i = 0; i < n; i++) {
            permutation[i] = i;
        }
        // Per-worker Fisher-Yates permutation so pooled workers sharing one watch frame
        // distribute evenly across equal-rank replicas rather than all picking index 0.
        for (int i = n - 1; i > 0; i--) {
            int j = workerRandom.nextInt(i + 1);
            int tmp = permutation[i];
            permutation[i] = permutation[j];
            permutation[j] = tmp;
        }

        List<RankedEntry> nextEntries = new ArrayList<RankedEntry>(n);
        Map<ServerKey, RankedEntry> nextByKey = new HashMap<ServerKey, RankedEntry>(n * 2);
        for (int i = 0; i < n; i++) {
            DiscoveryServer s = servers.get(i);
            ServerKey key = ServerKey.of(s);
            ServerHealth health = healthByKey.get(key);
            if (health == null) {
                health = new ServerHealth();
                healthByKey.put(key, health);
            }
            RankedEntry prev = entryByKey.get(key);
            // If readReady transitioned true -> false for a HEALTHY server, demote HEALTHY -> UNKNOWN
            // so traffic shifts cleanly onto read_ready=true peers.
            if (prev != null && prev.server.readReady() && !s.readReady() && health.state == HostState.HEALTHY) {
                health.state = HostState.UNKNOWN;
            }
            RankedEntry entry = new RankedEntry(key, s, health, permutation[i]);
            if (prev != null) {
                entry.attempted = prev.attempted;
            }
            nextEntries.add(entry);
            nextByKey.put(key, entry);
        }
        currentEntries = nextEntries;
        entryByKey = nextByKey;
        entriesSorted = false;
        nextPickIndex = 0;

        // Prune local health records for servers removed from the topology.
        Iterator<ServerKey> it = healthByKey.keySet().iterator();
        while (it.hasNext()) {
            if (!entryByKey.containsKey(it.next())) {
                it.remove();
            }
        }
    }

    private int roleRank(DiscoveryServerRole role) {
        if (QwpQueryClient.TARGET_ANY.equals(target)) {
            return role == DiscoveryServerRole.REPLICA ? 0 : 1;
        }
        return 0;
    }

    enum UpdateOutcome {
        UPDATED,
        DUPLICATE,
        STALE_IGNORED
    }

    public static final class EligibilitySummary {
        public final int eligible;
        public final int targetMatched;
        public final int totalServers;

        EligibilitySummary(int totalServers, int targetMatched, int eligible) {
            this.totalServers = totalServers;
            this.targetMatched = targetMatched;
            this.eligible = eligible;
        }
    }

    private static final class RankedEntry {
        final ServerHealth health;
        final ServerKey key;
        final DiscoveryServer server;
        final int workerOrder;
        boolean attempted;

        private RankedEntry(ServerKey key, DiscoveryServer server, ServerHealth health, int workerOrder) {
            this.key = key;
            this.server = server;
            this.health = health;
            this.workerOrder = workerOrder;
        }
    }

    private static final class ServerHealth {
        long lastSuccessEpoch;
        String observedZone;
        HostState state = HostState.UNKNOWN;
    }

    public static final class ServerKey {
        private final long endpointRevision;
        private final long generation;
        private final int hashCode;
        private final String nodeId;

        private ServerKey(String nodeId, long generation, long endpointRevision) {
            this.nodeId = nodeId;
            this.generation = generation;
            this.endpointRevision = endpointRevision;
            int h = nodeId.hashCode();
            h = 31 * h + (int) (generation ^ (generation >>> 32));
            h = 31 * h + (int) (endpointRevision ^ (endpointRevision >>> 32));
            this.hashCode = h;
        }

        static ServerKey of(DiscoveryServer server) {
            return new ServerKey(server.nodeId(), server.generation(), server.endpointRevision());
        }

        @Override
        public boolean equals(Object o) {
            if (this == o) {
                return true;
            }
            if (!(o instanceof ServerKey)) {
                return false;
            }
            ServerKey that = (ServerKey) o;
            return generation == that.generation
                    && endpointRevision == that.endpointRevision
                    && nodeId.equals(that.nodeId);
        }

        @Override
        public int hashCode() {
            return hashCode;
        }
    }
}
