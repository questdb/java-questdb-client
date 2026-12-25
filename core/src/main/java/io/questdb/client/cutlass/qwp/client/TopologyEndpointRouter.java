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
import java.util.HashMap;
import java.util.HashSet;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Random;
import java.util.Set;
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
 *   <li>Local observed {@link HostState} ({@code HEALTHY > UNKNOWN > TRANSIENT_REJECT > TRANSPORT_ERROR > TOPOLOGY_REJECT})</li>
 *   <li>Coordinator {@code readReady} ({@code true > false})</li>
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

    private final Set<ServerKey> attemptedThisRound = new HashSet<ServerKey>();
    private final String clientZone; // nullable
    private final Map<ServerKey, ServerHealth> healthByKey = new HashMap<ServerKey, ServerHealth>();
    private final Object lock = new Object();
    private final boolean strictZonePolicy;
    private final String target;
    private final Random workerRandom;
    private ManagedCursor currentCursor;
    private DiscoverySnapshot currentSnapshot;
    private List<RankedEntry> currentEntries = new ArrayList<RankedEntry>();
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
            attemptedThisRound.clear();
            if (!forgetClassifications) {
                return;
            }
            ServerKey stickyKey = null;
            long bestEpoch = -1L;
            for (int i = 0, n = currentEntries.size(); i < n; i++) {
                RankedEntry entry = currentEntries.get(i);
                if (!entry.server.readReady()) {
                    continue;
                }
                ServerHealth health = healthByKey.get(entry.key);
                if (health != null
                        && health.state == HostState.HEALTHY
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
        }
    }

    /**
     * Checks whether {@code connectedServer} is still valid in the latest topology snapshot:
     * still present with identical {@code (nodeId, generation, endpointRevision, qwpOrigin, tlsIdentity)},
     * still matches {@code target}, still {@code readReady == true}, and still satisfies
     * {@code zone_policy=strict} when enabled.
     */
    public boolean isConnectedServerStillValid(DiscoveryServer connectedServer) {
        if (connectedServer == null) {
            return false;
        }
        synchronized (lock) {
            if (currentSnapshot == null) {
                return true;
            }
            List<DiscoveryServer> servers = currentSnapshot.servers();
            for (int i = 0, n = servers.size(); i < n; i++) {
                DiscoveryServer s = servers.get(i);
                if (s.nodeId().equals(connectedServer.nodeId()) && s.generation() == connectedServer.generation()) {
                    if (s.endpointRevision() != connectedServer.endpointRevision()
                            || !s.qwpOrigin().equals(connectedServer.qwpOrigin())
                            || !s.tlsIdentity().equals(connectedServer.tlsIdentity())) {
                        return false;
                    }
                    if (!matchesTargetRole(s.role())) {
                        return false;
                    }
                    if (!s.readReady()) {
                        return false;
                    }
                    if (strictZonePolicy && !isStrictSameZone(s, healthByKey.get(ServerKey.of(s)))) {
                        return false;
                    }
                    return true;
                }
            }
            return false;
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

    public boolean hasSnapshot() {
        synchronized (lock) {
            return currentSnapshot != null;
        }
    }

    /**
     * Counts how many servers in the current snapshot satisfy both {@code target} and
     * {@code zone_policy}.
     */
    public EligibilitySummary summarizeEligibility() {
        synchronized (lock) {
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
                    if (!strictZonePolicy || isStrictSameZone(entry.server, healthByKey.get(entry.key))) {
                        eligible++;
                    }
                }
            }
            return new EligibilitySummary(total, targetMatched, eligible);
        }
    }

    /**
     * Picks the highest-priority eligible server not yet attempted in the current round, or
     * {@code null} when the round is exhausted or no eligible server exists.
     */
    public DiscoveryServer pickNext() {
        synchronized (lock) {
            RankedEntry best = null;
            int bestStateRank = Integer.MAX_VALUE;
            int bestReadyRank = Integer.MAX_VALUE;
            int bestZoneRank = Integer.MAX_VALUE;
            int bestRoleRank = Integer.MAX_VALUE;
            int bestTieBreak = Integer.MAX_VALUE;

            for (int i = 0, n = currentEntries.size(); i < n; i++) {
                RankedEntry entry = currentEntries.get(i);
                if (attemptedThisRound.contains(entry.key)) {
                    continue;
                }
                if (!matchesTargetRole(entry.server.role())) {
                    continue;
                }
                ServerHealth health = healthByKey.get(entry.key);
                if (strictZonePolicy && !isStrictSameZone(entry.server, health)) {
                    continue;
                }
                int stateRank = stateRank(health != null ? health.state : HostState.UNKNOWN);
                int readyRank = entry.server.readReady() ? 0 : 1;
                int zoneRank = zoneRank(effectiveZoneTier(entry.server, health));
                int roleRank = roleRank(entry.server.role());
                int tieBreak = entry.workerOrder;

                if (isBetter(
                        stateRank, readyRank, zoneRank, roleRank, tieBreak,
                        bestStateRank, bestReadyRank, bestZoneRank, bestRoleRank, bestTieBreak
                )) {
                    best = entry;
                    bestStateRank = stateRank;
                    bestReadyRank = readyRank;
                    bestZoneRank = zoneRank;
                    bestRoleRank = roleRank;
                    bestTieBreak = tieBreak;
                }
            }
            return best == null ? null : best.server;
        }
    }

    public void recordMidStreamFailure(DiscoveryServer server) {
        if (server == null) {
            return;
        }
        ServerKey key = ServerKey.of(server);
        synchronized (lock) {
            ServerHealth h = healthByKey.get(key);
            if (h != null && h.state == HostState.HEALTHY) {
                h.state = HostState.TRANSPORT_ERROR;
            }
        }
    }

    public void recordRoleReject(DiscoveryServer server, boolean isTransient) {
        if (server == null) {
            return;
        }
        ServerKey key = ServerKey.of(server);
        synchronized (lock) {
            ServerHealth h = getOrCreateHealthLocked(key);
            h.state = isTransient ? HostState.TRANSIENT_REJECT : HostState.TOPOLOGY_REJECT;
            attemptedThisRound.add(key);
        }
    }

    public void recordSuccess(DiscoveryServer server) {
        if (server == null) {
            return;
        }
        ServerKey key = ServerKey.of(server);
        synchronized (lock) {
            ServerHealth h = getOrCreateHealthLocked(key);
            h.state = HostState.HEALTHY;
            h.lastSuccessEpoch = ++successEpoch;
            attemptedThisRound.add(key);
        }
    }

    public void recordTransportError(DiscoveryServer server) {
        if (server == null) {
            return;
        }
        ServerKey key = ServerKey.of(server);
        synchronized (lock) {
            ServerHealth h = getOrCreateHealthLocked(key);
            h.state = HostState.TRANSPORT_ERROR;
            attemptedThisRound.add(key);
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
        ServerKey key = ServerKey.of(server);
        synchronized (lock) {
            ServerHealth h = getOrCreateHealthLocked(key);
            h.observedZone = trimmed;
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
     * Updates the router's topology snapshot if {@code cursor} is strictly newer than (or equal to)
     * the currently installed cursor. Ignores stale out-of-order lookups without regressing cursor.
     *
     * @return {@code true} if the snapshot was installed or updated; {@code false} if superseded by a newer cursor
     */
    public boolean updateTopology(ManagedCursor cursor, DiscoverySnapshot snapshot) {
        if (cursor == null || snapshot == null) {
            throw new IllegalArgumentException("cursor and snapshot cannot be null");
        }
        synchronized (lock) {
            if (currentCursor != null) {
                try {
                    ManagedCursor.Relation rel = currentCursor.validateProgressionTo(cursor);
                    if (rel == ManagedCursor.Relation.DUPLICATE
                            && currentSnapshot != null
                            && currentSnapshot.sameCanonicalTopology(snapshot)) {
                        return false;
                    }
                } catch (ManagedProtocolException e) {
                    if (e.getKind() == ManagedProtocolException.Kind.INDEX_REGRESSION
                            || (e.getKind() == ManagedProtocolException.Kind.DATABASE_REGRESSION
                            && cursor.databaseId() == null
                            && Long.compareUnsigned(cursor.index(), currentCursor.index()) < 0)) {
                        return false;
                    }
                    throw e;
                }
            }
            currentCursor = cursor;
            currentSnapshot = snapshot;
            rebuildEntriesLocked(snapshot);
            return true;
        }
    }

    private static boolean isBetter(
            int s1, int r1, int z1, int role1, int tie1,
            int s2, int r2, int z2, int role2, int tie2
    ) {
        if (s1 != s2) {
            return s1 < s2;
        }
        if (r1 != r2) {
            return r1 < r2;
        }
        if (z1 != z2) {
            return z1 < z2;
        }
        if (role1 != role2) {
            return role1 < role2;
        }
        return tie1 < tie2;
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

    private ServerHealth getOrCreateHealthLocked(ServerKey key) {
        ServerHealth h = healthByKey.get(key);
        if (h == null) {
            h = new ServerHealth();
            healthByKey.put(key, h);
        }
        return h;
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
        Set<ServerKey> activeKeys = new HashSet<ServerKey>(n * 2);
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
        for (int i = 0; i < n; i++) {
            DiscoveryServer s = servers.get(i);
            ServerKey key = ServerKey.of(s);
            activeKeys.add(key);
            nextEntries.add(new RankedEntry(key, s, permutation[i]));
        }
        currentEntries = nextEntries;

        // Prune local health records for servers removed from the topology.
        Iterator<ServerKey> it = healthByKey.keySet().iterator();
        while (it.hasNext()) {
            if (!activeKeys.contains(it.next())) {
                it.remove();
            }
        }
        attemptedThisRound.retainAll(activeKeys);
    }

    private int roleRank(DiscoveryServerRole role) {
        if (QwpQueryClient.TARGET_ANY.equals(target)) {
            return role == DiscoveryServerRole.REPLICA ? 0 : 1;
        }
        return 0;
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
        final ServerKey key;
        final DiscoveryServer server;
        final int workerOrder;

        private RankedEntry(ServerKey key, DiscoveryServer server, int workerOrder) {
            this.key = key;
            this.server = server;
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
        private final String nodeId;

        private ServerKey(String nodeId, long generation, long endpointRevision) {
            this.nodeId = nodeId;
            this.generation = generation;
            this.endpointRevision = endpointRevision;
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
            return Objects.hash(nodeId, Long.valueOf(generation), Long.valueOf(endpointRevision));
        }
    }
}
