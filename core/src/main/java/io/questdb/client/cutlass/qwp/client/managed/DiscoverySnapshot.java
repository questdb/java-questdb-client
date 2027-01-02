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

import java.util.ArrayList;
import java.util.Collections;
import java.util.Comparator;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;

/**
 * Unified read/write discovery projection ({@code { primary, servers }}) returned on
 * {@code WSS /v1/discovery} ({@code managed_types::discovery::DiscoveryTopology}).
 *
 * <p>Preserves coordinator-shuffled {@link #servers()} order for read load balancing, while
 * {@link #sameCanonicalTopology(DiscoverySnapshot)} compares canonical server sets sorted by
 * {@code node_id} so duplicate/resnapshot checks at the same Raft cursor are invariant to per-reply
 * CSPRNG replica shuffling.
 */
public final class DiscoverySnapshot {

    private static final Comparator<DiscoveryServer> BY_NODE_ID = new Comparator<DiscoveryServer>() {
        @Override
        public int compare(DiscoveryServer a, DiscoveryServer b) {
            return a.nodeId().compareTo(b.nodeId());
        }
    };

    private final PrimaryProjection primary;
    private final List<DiscoveryServer> servers;

    public DiscoverySnapshot(PrimaryProjection primary, List<DiscoveryServer> servers) {
        if (primary == null) {
            throw new ManagedProtocolException(
                    ManagedProtocolException.Kind.INVALID_JSON,
                    "DiscoverySnapshot.primary cannot be null"
            );
        }
        if (servers == null) {
            throw new ManagedProtocolException(
                    ManagedProtocolException.Kind.INVALID_JSON,
                    "DiscoverySnapshot.servers cannot be null"
            );
        }
        if (servers.size() > ManagedDiscoveryClient.MAX_DISCOVERY_SERVERS) {
            throw new ManagedProtocolException(
                    ManagedProtocolException.Kind.MESSAGE_TOO_LARGE,
                    "DiscoverySnapshot.servers exceeds " + ManagedDiscoveryClient.MAX_DISCOVERY_SERVERS
                            + " entries: " + servers.size()
            );
        }

        List<DiscoveryServer> copy = new ArrayList<DiscoveryServer>(servers.size());
        Set<String> seenNodeIds = new HashSet<String>(servers.size() * 2);
        DiscoveryServer primaryServer = null;

        for (int i = 0, n = servers.size(); i < n; i++) {
            DiscoveryServer server = servers.get(i);
            if (server == null) {
                throw new ManagedProtocolException(
                        ManagedProtocolException.Kind.INVALID_JSON,
                        "DiscoverySnapshot.servers entry cannot be null"
                );
            }
            if (!seenNodeIds.add(server.nodeId())) {
                throw new ManagedProtocolException(
                        ManagedProtocolException.Kind.INVALID_JSON,
                        "duplicate node_id in DiscoverySnapshot.servers: " + server.nodeId()
                );
            }
            if (server.role() == DiscoveryServerRole.PRIMARY) {
                if (primaryServer != null) {
                    throw new ManagedProtocolException(
                            ManagedProtocolException.Kind.INVALID_JSON,
                            "multiple primary entries in DiscoverySnapshot.servers"
                    );
                }
                primaryServer = server;
            }
            copy.add(server);
        }

        if (primary.kind() == PrimaryProjection.Kind.ACTIVE) {
            if (primaryServer == null) {
                throw new ManagedProtocolException(
                        ManagedProtocolException.Kind.INVALID_JSON,
                        "active primary projection requires a matching primary entry in servers"
                );
            }
            if (!primaryServer.matchesActivePrimary(primary.binding())) {
                throw new ManagedProtocolException(
                        ManagedProtocolException.Kind.INVALID_JSON,
                        "primary entry in servers does not match active primary binding"
                );
            }
        } else if (primaryServer != null) {
            throw new ManagedProtocolException(
                    ManagedProtocolException.Kind.INVALID_JSON,
                    "primary entry present in servers when no active primary is published"
            );
        }

        this.primary = primary;
        this.servers = Collections.unmodifiableList(copy);
    }

    /**
     * Convenience factory for a single-primary snapshot with {@code readReady = true} and no replicas.
     */
    public static DiscoverySnapshot activePrimaryOnly(ManagedBinding binding, String zone, boolean readReady) {
        if (binding == null) {
            throw new IllegalArgumentException("binding cannot be null");
        }
        DiscoveryServer primaryServer = new DiscoveryServer(
                binding.grant().owner().nodeId(),
                binding.grant().owner().generation(),
                binding.endpointRevision(),
                DiscoveryServerRole.PRIMARY,
                binding.qwpOrigin(),
                binding.tlsIdentity(),
                zone,
                readReady
        );
        return new DiscoverySnapshot(
                PrimaryProjection.active(binding),
                Collections.singletonList(primaryServer)
        );
    }

    public static DiscoverySnapshot bindingRefused(String reason) {
        return new DiscoverySnapshot(PrimaryProjection.bindingRefused(reason), Collections.<DiscoveryServer>emptyList());
    }

    public static DiscoverySnapshot fromJsonMap(Map<String, Object> obj) {
        StrictMc1Json.requireExactKeys(obj, "DiscoveryTopology", "primary", "servers");
        PrimaryProjection primary = PrimaryProjection.fromJsonMap(
                StrictMc1Json.requireObject(obj, "primary", "DiscoveryTopology")
        );
        Object serversVal = obj.get("servers");
        if (!(serversVal instanceof List)) {
            throw new ManagedProtocolException(
                    ManagedProtocolException.Kind.INVALID_JSON,
                    "DiscoveryTopology.servers must be a JSON array"
            );
        }
        List<?> rawList = (List<?>) serversVal;
        if (rawList.size() > ManagedDiscoveryClient.MAX_DISCOVERY_SERVERS) {
            throw new ManagedProtocolException(
                    ManagedProtocolException.Kind.MESSAGE_TOO_LARGE,
                    "DiscoveryTopology.servers exceeds " + ManagedDiscoveryClient.MAX_DISCOVERY_SERVERS
                            + " entries: " + rawList.size()
            );
        }
        List<DiscoveryServer> parsedServers = new ArrayList<DiscoveryServer>(rawList.size());
        for (int i = 0, n = rawList.size(); i < n; i++) {
            Object item = rawList.get(i);
            if (!(item instanceof Map)) {
                throw new ManagedProtocolException(
                        ManagedProtocolException.Kind.INVALID_JSON,
                        "DiscoveryTopology.servers[" + i + "] must be a JSON object"
                );
            }
            @SuppressWarnings("unchecked")
            Map<String, Object> itemMap = (Map<String, Object>) item;
            parsedServers.add(DiscoveryServer.fromJsonMap(itemMap));
        }
        DiscoverySnapshot snap = new DiscoverySnapshot(primary, parsedServers);
        // Enforce MAX_DISCOVERY_TOPOLOGY_JSON_BYTES (64,512 bytes) matching managed_types::DiscoveryTopology::validate(),
        // computed directly without allocating an intermediate JSON AST or 64 KiB String.
        int encodedLen = computeCanonicalJsonUtf8Length(primary, parsedServers);
        if (encodedLen > ManagedDiscoveryClient.MAX_DISCOVERY_TOPOLOGY_JSON_BYTES) {
            throw new ManagedProtocolException(
                    ManagedProtocolException.Kind.MESSAGE_TOO_LARGE,
                    "DiscoveryTopology JSON exceeds "
                            + ManagedDiscoveryClient.MAX_DISCOVERY_TOPOLOGY_JSON_BYTES
                            + " bytes: " + encodedLen
            );
        }
        return snap;
    }

    public static DiscoverySnapshot noActive(String reason) {
        return new DiscoverySnapshot(PrimaryProjection.noActive(reason), Collections.<DiscoveryServer>emptyList());
    }

    public static DiscoverySnapshot noActive(String reason, List<DiscoveryServer> replicas) {
        return new DiscoverySnapshot(PrimaryProjection.noActive(reason), replicas);
    }

    public ManagedBinding activeBinding() {
        return primary.binding();
    }

    /**
     * Returns {@code true} iff the primary projection reports {@code no_active} with
     * {@link PrimaryProjection#REASON_PLANNED_UPGRADE} ({@code "planned_upgrade"}).
     */
    public boolean isPlannedUpgrade() {
        return primary.isPlannedUpgrade();
    }

    @Override
    public boolean equals(Object o) {
        if (this == o) {
            return true;
        }
        if (!(o instanceof DiscoverySnapshot)) {
            return false;
        }
        DiscoverySnapshot that = (DiscoverySnapshot) o;
        return primary.equals(that.primary) && servers.equals(that.servers);
    }

    @Override
    public int hashCode() {
        return Objects.hash(primary, servers);
    }

    public PrimaryProjection primary() {
        return primary;
    }

    /**
     * Compares two snapshots for canonical equivalence (identical {@link #primary()} and identical
     * set of {@link #servers()} sorted by {@code node_id}), ignoring per-reply replica shuffle order.
     */
    public boolean sameCanonicalTopology(DiscoverySnapshot other) {
        if (this == other) {
            return true;
        }
        if (other == null) {
            return false;
        }
        if (!primary.equals(other.primary) || servers.size() != other.servers.size()) {
            return false;
        }
        if (servers.equals(other.servers)) {
            return true;
        }
        List<DiscoveryServer> left = new ArrayList<DiscoveryServer>(servers);
        List<DiscoveryServer> right = new ArrayList<DiscoveryServer>(other.servers);
        Collections.sort(left, BY_NODE_ID);
        Collections.sort(right, BY_NODE_ID);
        return left.equals(right);
    }

    public List<DiscoveryServer> servers() {
        return servers;
    }

    public Map<String, Object> toJsonMap() {
        Map<String, Object> m = new LinkedHashMap<String, Object>(2);
        m.put("primary", primary.toJsonMap());
        List<Map<String, Object>> serverMaps = new ArrayList<Map<String, Object>>(servers.size());
        for (int i = 0, n = servers.size(); i < n; i++) {
            serverMaps.add(servers.get(i).toJsonMap());
        }
        m.put("servers", serverMaps);
        return m;
    }

    @Override
    public String toString() {
        return "DiscoverySnapshot{primary=" + primary + ", servers=" + servers.size() + '}';
    }

    /**
     * Computes the exact UTF-8 byte length of {@code StrictMc1Json.encodeCanonical(toJsonMap())}
     * with zero heap allocations.
     */
    public static int computeCanonicalJsonUtf8Length(PrimaryProjection primary, List<DiscoveryServer> servers) {
        // {"primary":<primary>,"servers":[<s0>,<s1>,...]}
        // Fixed wrapper bytes: {"primary": (11) + ,"servers":[ (12) + ]} (2) = 25.
        int len = 25 + primaryCanonicalJsonUtf8Length(primary);
        int n = servers.size();
        if (n > 1) {
            len += n - 1;
        }
        for (int i = 0; i < n; i++) {
            len += serverCanonicalJsonUtf8Length(servers.get(i));
        }
        return len;
    }

    private static int jsonStringUtf8Length(String s) {
        int len = 2; // opening and closing quotes
        for (int i = 0, n = s.length(); i < n; i++) {
            char c = s.charAt(i);
            switch (c) {
                case '"':
                case '\\':
                case '\b':
                case '\f':
                case '\n':
                case '\r':
                case '\t':
                    len += 2;
                    break;
                default:
                    if (c < 0x20) {
                        len += 6;
                    } else if (c < 0x80) {
                        len += 1;
                    } else if (c < 0x800) {
                        len += 2;
                    } else if (Character.isHighSurrogate(c)
                            && i + 1 < n
                            && Character.isLowSurrogate(s.charAt(i + 1))) {
                        len += 4;
                        i++;
                    } else {
                        len += 3;
                    }
                    break;
            }
        }
        return len;
    }

    private static int primaryCanonicalJsonUtf8Length(PrimaryProjection primary) {
        PrimaryProjection.Kind kind = primary.kind();
        if (kind == PrimaryProjection.Kind.ACTIVE) {
            // {"binding":<canonicalJson>,"outcome":"active"} -> 11 + bindingLen + 20 = 31 + bindingLen
            return 31 + primary.binding().canonicalJson().length();
        }
        if (kind == PrimaryProjection.Kind.NO_ACTIVE) {
            // {"outcome":"no_active","reason":<jsonString>} -> 32 + reasonLen + 1 = 33 + reasonLen
            return 33 + jsonStringUtf8Length(primary.reason());
        }
        // {"outcome":"binding_refused","reason":<jsonString>} -> 38 + reasonLen + 1 = 39 + reasonLen
        return 39 + jsonStringUtf8Length(primary.reason());
    }

    private static int serverCanonicalJsonUtf8Length(DiscoveryServer s) {
        // {"endpoint_revision":<str>,"generation":<str>,"node_id":<str>,"qwp_origin":<str>,
        //  "read_ready":<bool>,"role":<str>,"tls_identity":<str>,"zone":<null|str>}
        // Fixed structural bytes: 21+14+11+14+14+8+16+8+1 = 107.
        int len = 107;
        len += 2 + unsignedDecimalLength(s.endpointRevision());
        len += 2 + unsignedDecimalLength(s.generation());
        len += jsonStringUtf8Length(s.nodeId());
        len += jsonStringUtf8Length(s.qwpOrigin());
        len += s.readReady() ? 4 : 5;
        len += 2 + s.role().wireValue().length();
        len += jsonStringUtf8Length(s.tlsIdentity());
        String zone = s.zone();
        len += zone == null ? 4 : jsonStringUtf8Length(zone);
        return len;
    }

    private static int unsignedDecimalLength(long v) {
        if (v < 0L) {
            // 10^19 = 10_000_000_000_000_000_000UL = -8446744073709551616L
            return Long.compareUnsigned(v, -8446744073709551616L) >= 0 ? 20 : 19;
        }
        int digits = 1;
        long x = v;
        while (x >= 10L) {
            x /= 10L;
            digits++;
        }
        return digits;
    }
}
