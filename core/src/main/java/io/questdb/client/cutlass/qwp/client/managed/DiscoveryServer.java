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

import java.net.URI;
import java.net.URISyntaxException;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Objects;

/**
 * Single eligible QuestDB server advertised by the coordinator on {@code WSS /v1/discovery}
 * ({@code managed_types::discovery::DiscoveryServer}).
 */
public final class DiscoveryServer {

    public static final int MAX_QWP_ORIGIN_BYTES = ManagedBinding.MAX_QWP_ORIGIN_BYTES;
    public static final int MAX_TLS_IDENTITY_BYTES = ManagedBinding.MAX_TLS_IDENTITY_BYTES;
    public static final int MAX_ZONE_BYTES = 64;

    private final long endpointRevision;
    private final long generation;
    private final String nodeId;
    private final String parsedHost;
    private final int parsedPort;
    private final String parsedReadPath;
    private final String qwpOrigin;
    private final boolean readReady;
    private final DiscoveryServerRole role;
    private final String tlsIdentity;
    private final String zone; // nullable

    public DiscoveryServer(
            String nodeId,
            long generation,
            long endpointRevision,
            DiscoveryServerRole role,
            String qwpOrigin,
            String tlsIdentity,
            String zone,
            boolean readReady
    ) {
        this.nodeId = StrictMc1Json.validateLowerUuid(nodeId, "DiscoveryServer.node_id");
        if (generation == 0L) {
            throw new ManagedProtocolException(
                    ManagedProtocolException.Kind.INVALID_JSON,
                    "DiscoveryServer.generation must be >= 1"
            );
        }
        if (endpointRevision == 0L) {
            throw new ManagedProtocolException(
                    ManagedProtocolException.Kind.INVALID_JSON,
                    "DiscoveryServer.endpoint_revision must be >= 1"
            );
        }
        if (role == null) {
            throw new ManagedProtocolException(
                    ManagedProtocolException.Kind.INVALID_JSON,
                    "DiscoveryServer.role cannot be null"
            );
        }
        this.generation = generation;
        this.endpointRevision = endpointRevision;
        this.role = role;

        ParsedOrigin parsed = parseAndValidateOrigin(qwpOrigin);
        this.qwpOrigin = qwpOrigin;
        this.parsedHost = parsed.host;
        this.parsedPort = parsed.port;
        this.parsedReadPath = parsed.readPath;

        if (tlsIdentity == null
                || tlsIdentity.isEmpty()
                || tlsIdentity.length() > MAX_TLS_IDENTITY_BYTES
                || !StrictMc1Json.isPrintableAsciiNoWs(tlsIdentity)) {
            throw new ManagedProtocolException(
                    ManagedProtocolException.Kind.INVALID_JSON,
                    "DiscoveryServer.tls_identity must be 1..=256 printable ASCII bytes without whitespace"
            );
        }
        this.tlsIdentity = tlsIdentity;

        if (zone != null) {
            validateWireZoneName(zone);
        }
        this.zone = zone;
        this.readReady = readReady;
    }

    public static DiscoveryServer fromJsonMap(Map<String, Object> map) {
        StrictMc1Json.requireExactKeys(
                map,
                "DiscoveryServer",
                "node_id",
                "generation",
                "endpoint_revision",
                "role",
                "qwp_origin",
                "tls_identity",
                "zone",
                "read_ready"
        );
        Object readyObj = map.get("read_ready");
        if (!(readyObj instanceof Boolean)) {
            throw new ManagedProtocolException(
                    ManagedProtocolException.Kind.INVALID_JSON,
                    "DiscoveryServer.read_ready must be a boolean"
            );
        }
        return new DiscoveryServer(
                StrictMc1Json.requireString(map, "node_id", "DiscoveryServer"),
                StrictMc1Json.parsePositiveCounter(
                        StrictMc1Json.requireString(map, "generation", "DiscoveryServer"),
                        "DiscoveryServer.generation"
                ),
                StrictMc1Json.parsePositiveCounter(
                        StrictMc1Json.requireString(map, "endpoint_revision", "DiscoveryServer"),
                        "DiscoveryServer.endpoint_revision"
                ),
                DiscoveryServerRole.fromWireValue(
                        StrictMc1Json.requireString(map, "role", "DiscoveryServer")
                ),
                StrictMc1Json.requireString(map, "qwp_origin", "DiscoveryServer"),
                StrictMc1Json.requireString(map, "tls_identity", "DiscoveryServer"),
                StrictMc1Json.optionalNullableString(map, "zone", "DiscoveryServer"),
                ((Boolean) readyObj).booleanValue()
        );
    }

    public static void validateWireZoneName(String zone) {
        if (zone == null || zone.isEmpty() || zone.length() > MAX_ZONE_BYTES) {
            throw new ManagedProtocolException(
                    ManagedProtocolException.Kind.INVALID_JSON,
                    "DiscoveryServer.zone must be 1..=64 ASCII bytes"
            );
        }
        char first = zone.charAt(0);
        if (!((first >= 'a' && first <= 'z') || (first >= '0' && first <= '9'))) {
            throw new ManagedProtocolException(
                    ManagedProtocolException.Kind.INVALID_JSON,
                    "DiscoveryServer.zone must start with [a-z0-9]"
            );
        }
        for (int i = 1, n = zone.length(); i < n; i++) {
            char c = zone.charAt(i);
            if (!((c >= 'a' && c <= 'z') || (c >= '0' && c <= '9') || c == '.' || c == '_' || c == '-')) {
                throw new ManagedProtocolException(
                        ManagedProtocolException.Kind.INVALID_JSON,
                        "DiscoveryServer.zone contains invalid character"
                );
            }
        }
    }

    public long endpointRevision() {
        return endpointRevision;
    }

    @Override
    public boolean equals(Object o) {
        if (this == o) {
            return true;
        }
        if (!(o instanceof DiscoveryServer)) {
            return false;
        }
        DiscoveryServer that = (DiscoveryServer) o;
        return generation == that.generation
                && endpointRevision == that.endpointRevision
                && readReady == that.readReady
                && nodeId.equals(that.nodeId)
                && role == that.role
                && qwpOrigin.equals(that.qwpOrigin)
                && tlsIdentity.equals(that.tlsIdentity)
                && Objects.equals(zone, that.zone);
    }

    public long generation() {
        return generation;
    }

    @Override
    public int hashCode() {
        return Objects.hash(
                nodeId,
                Long.valueOf(generation),
                Long.valueOf(endpointRevision),
                role,
                qwpOrigin,
                tlsIdentity,
                zone,
                Boolean.valueOf(readReady)
        );
    }

    /**
     * Returns {@code true} iff this server entry matches the exact incarnation and endpoint of {@code binding}.
     */
    public boolean matchesActivePrimary(ManagedBinding binding) {
        if (binding == null) {
            return false;
        }
        return role == DiscoveryServerRole.PRIMARY
                && nodeId.equals(binding.grant().owner().nodeId())
                && generation == binding.grant().owner().generation()
                && endpointRevision == binding.endpointRevision()
                && qwpOrigin.equals(binding.qwpOrigin())
                && tlsIdentity.equals(binding.tlsIdentity());
    }

    public String nodeId() {
        return nodeId;
    }

    public String parsedHost() {
        return parsedHost;
    }

    public int parsedPort() {
        return parsedPort;
    }

    public String parsedReadPath() {
        return parsedReadPath;
    }

    public String qwpOrigin() {
        return qwpOrigin;
    }

    public boolean readReady() {
        return readReady;
    }

    public DiscoveryServerRole role() {
        return role;
    }

    public String tlsIdentity() {
        return tlsIdentity;
    }

    public Map<String, Object> toJsonMap() {
        Map<String, Object> m = new LinkedHashMap<String, Object>(8);
        m.put("endpoint_revision", Long.toUnsignedString(endpointRevision));
        m.put("generation", Long.toUnsignedString(generation));
        m.put("node_id", nodeId);
        m.put("qwp_origin", qwpOrigin);
        m.put("read_ready", Boolean.valueOf(readReady));
        m.put("role", role.wireValue());
        m.put("tls_identity", tlsIdentity);
        m.put("zone", zone);
        return m;
    }

    @Override
    public String toString() {
        return "DiscoveryServer{nodeId='" + nodeId
                + "', generation=" + Long.toUnsignedString(generation)
                + ", endpointRevision=" + Long.toUnsignedString(endpointRevision)
                + ", role=" + role
                + ", qwpOrigin='" + qwpOrigin
                + "', tlsIdentity='" + tlsIdentity
                + "', zone='" + zone
                + "', readReady=" + readReady + '}';
    }

    public String zone() {
        return zone;
    }

    private static ParsedOrigin parseAndValidateOrigin(String qwpOrigin) {
        if (qwpOrigin == null
                || qwpOrigin.isEmpty()
                || qwpOrigin.length() > MAX_QWP_ORIGIN_BYTES
                || !StrictMc1Json.isPrintableAsciiNoWs(qwpOrigin)) {
            throw new ManagedProtocolException(
                    ManagedProtocolException.Kind.INVALID_JSON,
                    "DiscoveryServer.qwp_origin must be 1..=2048 printable ASCII bytes without whitespace"
            );
        }
        String rest;
        if (qwpOrigin.startsWith("https://")) {
            rest = qwpOrigin.substring("https://".length());
        } else if (qwpOrigin.startsWith("wss://")) {
            rest = qwpOrigin.substring("wss://".length());
        } else {
            throw new ManagedProtocolException(
                    ManagedProtocolException.Kind.INVALID_JSON,
                    "DiscoveryServer.qwp_origin must use lowercase 'https://' or 'wss://'"
            );
        }
        int authorityEnd = rest.length();
        for (int i = 0, n = rest.length(); i < n; i++) {
            char c = rest.charAt(i);
            if (c == '?' || c == '#') {
                throw new ManagedProtocolException(
                        ManagedProtocolException.Kind.INVALID_JSON,
                        "DiscoveryServer.qwp_origin must not contain query or fragment"
                );
            }
            if (authorityEnd == n) {
                if (c == '/') {
                    authorityEnd = i;
                } else if (c == '@' || c == '\\') {
                    throw new ManagedProtocolException(
                            ManagedProtocolException.Kind.INVALID_JSON,
                            "DiscoveryServer.qwp_origin authority must not contain '@' or '\\'"
                    );
                }
            }
        }
        String rawAuthority = rest.substring(0, authorityEnd);
        if (rawAuthority.isEmpty()) {
            throw new ManagedProtocolException(
                    ManagedProtocolException.Kind.INVALID_JSON,
                    "DiscoveryServer.qwp_origin authority cannot be empty"
            );
        }
        URI uri;
        try {
            uri = new URI(qwpOrigin);
        } catch (URISyntaxException e) {
            throw new ManagedProtocolException(
                    ManagedProtocolException.Kind.INVALID_JSON,
                    "DiscoveryServer.qwp_origin is not a valid URI"
            );
        }
        String rawHost = uri.getHost();
        if (rawHost == null || rawHost.isEmpty()) {
            throw new ManagedProtocolException(
                    ManagedProtocolException.Kind.INVALID_JSON,
                    "DiscoveryServer.qwp_origin must specify a valid host"
            );
        }
        String host = (rawHost.startsWith("[") && rawHost.endsWith("]") && rawHost.length() > 2)
                ? rawHost.substring(1, rawHost.length() - 1)
                : rawHost;
        int port = uri.getPort();
        if (port < 0) {
            // Check explicit ':0' or trailing ':' which URI parses as -1 or fails
            if (rawAuthority.endsWith(":")) {
                throw new ManagedProtocolException(
                        ManagedProtocolException.Kind.INVALID_JSON,
                        "DiscoveryServer.qwp_origin has empty port"
                );
            }
            port = 443;
        }
        if (port < 1 || port > 65_535) {
            throw new ManagedProtocolException(
                    ManagedProtocolException.Kind.INVALID_JSON,
                    "DiscoveryServer.qwp_origin port out of range: " + port
            );
        }
        String rawPath = uri.getRawPath();
        String readPath = (rawPath == null || rawPath.isEmpty() || "/".equals(rawPath)) ? "/read/v1" : rawPath;
        return new ParsedOrigin(host, port, readPath);
    }

    private static final class ParsedOrigin {
        final String host;
        final int port;
        final String readPath;

        private ParsedOrigin(String host, int port, String readPath) {
            this.host = host;
            this.port = port;
            this.readPath = readPath;
        }
    }
}
