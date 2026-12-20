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
import java.nio.charset.StandardCharsets;
import java.util.Arrays;
import java.util.Base64;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Objects;

/**
 * Seam 2 canonical QWP primary binding carried in {@code X-QWP-Managed-Binding}.
 *
 * <p>Intentionally omits the Raft {@link ManagedCursor}: the QuestDB primary need not know the
 * coordinator's latest unrelated log index to validate an incoming QWP handshake.
 *
 * <p>Enforces byte-for-byte parity with Rust {@code managed-types::ActivePrimary} and
 * {@code coordinator-client::qwp}:
 * <ul>
 *   <li>Canonical ASCII JSON (sorted keys, no whitespace, decimal-string counters) &le; 4,096 B</li>
 *   <li>Unpadded base64url header value &le; 5,462 B</li>
 *   <li>Direct TLS {@code wss://} or {@code https://} origin (no userinfo, no fragment)</li>
 * </ul>
 */
public final class ManagedBinding {

    public static final String HEADER_BINDING = "X-QWP-Managed-Binding";
    public static final String HEADER_DURABLE_ACK = "X-QWP-Request-Durable-Ack";
    public static final String HEADER_FORMAT = "X-QWP-Managed-Format";
    public static final int MAX_BINDING_HEADER_BYTES = 5462;
    public static final int MAX_BINDING_JSON_BYTES = 4096;
    public static final int MAX_QWP_ORIGIN_BYTES = 2048;
    public static final int MAX_TLS_IDENTITY_BYTES = 256;
    public static final int MIN_HTTP_HEADER_CAPACITY_BYTES = 16_384;

    private final ManagedIntentRef activeIntent;
    private final String base64UrlBinding;
    private final String canonicalJson;
    private final String databaseId;
    private final long endpointRevision;
    private final long epoch;
    private final ManagedGrantRef grant;
    private final String parsedHost;
    private final String parsedPath;
    private final int parsedPort;
    private final String qwpOrigin;
    private final ManagedScope scope;
    private final String tlsIdentity;

    public ManagedBinding(
            ManagedScope scope,
            String databaseId,
            ManagedIntentRef activeIntent,
            long epoch,
            ManagedGrantRef grant,
            long endpointRevision,
            String qwpOrigin,
            String tlsIdentity
    ) {
        if (scope == null) {
            throw new ManagedProtocolException(ManagedProtocolException.Kind.BINDING_INVALID, "scope cannot be null");
        }
        if (activeIntent == null) {
            throw new ManagedProtocolException(ManagedProtocolException.Kind.BINDING_INVALID, "active_intent cannot be null");
        }
        if (grant == null) {
            throw new ManagedProtocolException(ManagedProtocolException.Kind.BINDING_INVALID, "grant cannot be null");
        }
        if (epoch == 0L) {
            throw new ManagedProtocolException(ManagedProtocolException.Kind.BINDING_INVALID, "epoch must be >= 1");
        }
        if (endpointRevision == 0L) {
            throw new ManagedProtocolException(ManagedProtocolException.Kind.BINDING_INVALID, "endpoint_revision must be >= 1");
        }
        this.scope = scope;
        this.databaseId = StrictMc1Json.validateDataId(databaseId, "Binding.database_id");
        this.activeIntent = activeIntent;
        this.epoch = epoch;
        this.grant = grant;
        this.endpointRevision = endpointRevision;

        if (qwpOrigin == null || qwpOrigin.isEmpty() || qwpOrigin.length() > MAX_QWP_ORIGIN_BYTES
                || !StrictMc1Json.isPrintableAsciiNoWs(qwpOrigin)) {
            throw new ManagedProtocolException(
                    ManagedProtocolException.Kind.BINDING_INVALID,
                    "qwp_origin must be 1..=2048 printable ASCII bytes without whitespace"
            );
        }
        URI uri;
        try {
            uri = new URI(qwpOrigin);
        } catch (URISyntaxException e) {
            throw new ManagedProtocolException(
                    ManagedProtocolException.Kind.BINDING_INVALID,
                    "qwp_origin is not a valid URI: " + qwpOrigin,
                    e
            );
        }
        String scheme = uri.getScheme();
        if (!"wss".equals(scheme) && !"https".equals(scheme)) {
            throw new ManagedProtocolException(
                    ManagedProtocolException.Kind.BINDING_INVALID,
                    "qwp_origin must use direct TLS scheme wss:// or https://"
            );
        }
        if (uri.getRawUserInfo() != null) {
            throw new ManagedProtocolException(
                    ManagedProtocolException.Kind.BINDING_INVALID,
                    "qwp_origin must not contain userinfo"
            );
        }
        if (uri.getRawFragment() != null) {
            throw new ManagedProtocolException(
                    ManagedProtocolException.Kind.BINDING_INVALID,
                    "qwp_origin must not contain fragment"
            );
        }
        String host = uri.getHost();
        if (host == null || host.isEmpty()) {
            throw new ManagedProtocolException(
                    ManagedProtocolException.Kind.BINDING_INVALID,
                    "qwp_origin must specify a host"
            );
        }
        int port = uri.getPort();
        if (port < 0) {
            port = 443;
        }
        if (port < 1 || port > 65_535) {
            throw new ManagedProtocolException(
                    ManagedProtocolException.Kind.BINDING_INVALID,
                    "qwp_origin port out of range: " + port
            );
        }
        String rawPath = uri.getRawPath();
        if (rawPath == null || rawPath.isEmpty() || "/".equals(rawPath)) {
            rawPath = "/write/v4";
        }
        if (uri.getRawQuery() != null && !uri.getRawQuery().isEmpty()) {
            rawPath = rawPath + "?" + uri.getRawQuery();
        }
        this.qwpOrigin = qwpOrigin;
        this.parsedHost = host;
        this.parsedPort = port;
        this.parsedPath = rawPath;

        if (tlsIdentity == null || tlsIdentity.isEmpty() || tlsIdentity.length() > MAX_TLS_IDENTITY_BYTES
                || !StrictMc1Json.isPrintableAsciiNoWs(tlsIdentity)) {
            throw new ManagedProtocolException(
                    ManagedProtocolException.Kind.BINDING_INVALID,
                    "tls_identity must be 1..=256 printable ASCII bytes without whitespace"
            );
        }
        this.tlsIdentity = tlsIdentity;

        byte[] canonicalBytes = StrictMc1Json.encodeCanonicalBytes(toJsonMap());
        String encoded = Base64.getUrlEncoder().withoutPadding().encodeToString(canonicalBytes);
        if (canonicalBytes.length > MAX_BINDING_JSON_BYTES || encoded.length() > MAX_BINDING_HEADER_BYTES) {
            throw new ManagedProtocolException(
                    ManagedProtocolException.Kind.BINDING_TOO_LARGE,
                    "binding exceeds Seam 2 cap [decodedBytes=" + canonicalBytes.length
                            + ", encodedBytes=" + encoded.length() + ']'
            );
        }
        this.canonicalJson = new String(canonicalBytes, StandardCharsets.US_ASCII);
        this.base64UrlBinding = encoded;
    }

    public static ManagedBinding fromJsonMap(Map<String, Object> map) {
        StrictMc1Json.requireExactKeys(
                map,
                "Binding",
                "scope",
                "database_id",
                "active_intent",
                "epoch",
                "grant",
                "endpoint_revision",
                "qwp_origin",
                "tls_identity"
        );
        return new ManagedBinding(
                ManagedScope.fromJsonMap(StrictMc1Json.requireObject(map, "scope", "Binding")),
                StrictMc1Json.requireString(map, "database_id", "Binding"),
                ManagedIntentRef.fromJsonMap(StrictMc1Json.requireObject(map, "active_intent", "Binding")),
                StrictMc1Json.parsePositiveCounter(
                        StrictMc1Json.requireString(map, "epoch", "Binding"),
                        "Binding.epoch"
                ),
                ManagedGrantRef.fromJsonMap(StrictMc1Json.requireObject(map, "grant", "Binding")),
                StrictMc1Json.parsePositiveCounter(
                        StrictMc1Json.requireString(map, "endpoint_revision", "Binding"),
                        "Binding.endpoint_revision"
                ),
                StrictMc1Json.requireString(map, "qwp_origin", "Binding"),
                StrictMc1Json.requireString(map, "tls_identity", "Binding")
        );
    }

    /**
     * Strictly decodes and verifies an unpadded base64url {@code X-QWP-Managed-Binding} header
     * value, rejecting padding, invalid base64url characters, oversized payloads, non-canonical
     * JSON, duplicate/unknown JSON fields, or invalid field formats.
     */
    public static ManagedBinding parseCanonicalHeader(String headerValue) {
        if (headerValue == null || headerValue.isEmpty()) {
            throw new ManagedProtocolException(
                    ManagedProtocolException.Kind.BINDING_INVALID,
                    "X-QWP-Managed-Binding header is empty"
            );
        }
        if (headerValue.length() > MAX_BINDING_HEADER_BYTES) {
            throw new ManagedProtocolException(
                    ManagedProtocolException.Kind.BINDING_TOO_LARGE,
                    "X-QWP-Managed-Binding exceeds " + MAX_BINDING_HEADER_BYTES + " bytes: " + headerValue.length()
            );
        }
        for (int i = 0, n = headerValue.length(); i < n; i++) {
            char c = headerValue.charAt(i);
            if (c == '=') {
                throw new ManagedProtocolException(
                        ManagedProtocolException.Kind.BINDING_INVALID,
                        "X-QWP-Managed-Binding must be unpadded base64url"
                );
            }
            boolean valid = (c >= 'A' && c <= 'Z')
                    || (c >= 'a' && c <= 'z')
                    || (c >= '0' && c <= '9')
                    || c == '-' || c == '_';
            if (!valid) {
                throw new ManagedProtocolException(
                        ManagedProtocolException.Kind.BINDING_INVALID,
                        "X-QWP-Managed-Binding contains invalid base64url character"
                );
            }
        }
        byte[] decoded;
        try {
            decoded = Base64.getUrlDecoder().decode(headerValue);
        } catch (IllegalArgumentException e) {
            throw new ManagedProtocolException(
                    ManagedProtocolException.Kind.BINDING_INVALID,
                    "X-QWP-Managed-Binding base64url decode failed",
                    e
            );
        }
        if (decoded.length > MAX_BINDING_JSON_BYTES) {
            throw new ManagedProtocolException(
                    ManagedProtocolException.Kind.BINDING_TOO_LARGE,
                    "decoded Binding JSON exceeds " + MAX_BINDING_JSON_BYTES + " bytes: " + decoded.length
            );
        }
        Map<String, Object> obj = StrictMc1Json.parseObject(decoded, MAX_BINDING_JSON_BYTES);
        ManagedBinding binding = fromJsonMap(obj);
        byte[] recanon = binding.canonicalJson.getBytes(StandardCharsets.US_ASCII);
        if (!Arrays.equals(recanon, decoded)) {
            throw new ManagedProtocolException(
                    ManagedProtocolException.Kind.NON_CANONICAL_JSON,
                    "X-QWP-Managed-Binding JSON is not in canonical mc/1 form"
            );
        }
        // Reject non-canonical trailing base64url bit padding as well.
        if (!binding.base64UrlBinding.equals(headerValue)) {
            throw new ManagedProtocolException(
                    ManagedProtocolException.Kind.NON_CANONICAL_JSON,
                    "X-QWP-Managed-Binding base64url encoding is not canonical"
            );
        }
        return binding;
    }

    public ManagedIntentRef activeIntent() {
        return activeIntent;
    }

    public String base64UrlBinding() {
        return base64UrlBinding;
    }

    public String canonicalJson() {
        return canonicalJson;
    }

    public String databaseId() {
        return databaseId;
    }

    public long endpointRevision() {
        return endpointRevision;
    }

    public long epoch() {
        return epoch;
    }

    @Override
    public boolean equals(Object o) {
        if (this == o) {
            return true;
        }
        if (!(o instanceof ManagedBinding)) {
            return false;
        }
        ManagedBinding that = (ManagedBinding) o;
        return epoch == that.epoch
                && endpointRevision == that.endpointRevision
                && scope.equals(that.scope)
                && databaseId.equals(that.databaseId)
                && activeIntent.equals(that.activeIntent)
                && grant.equals(that.grant)
                && qwpOrigin.equals(that.qwpOrigin)
                && tlsIdentity.equals(that.tlsIdentity);
    }

    /**
     * Returns the first differing binding field name against {@code other}, or {@code null} when
     * identical. Useful for diagnosing {@code endpoint_reuse} refusals.
     */
    public String firstMismatchField(ManagedBinding other) {
        if (other == null) {
            return "binding";
        }
        if (!scope.equals(other.scope)) {
            return "scope";
        }
        if (!databaseId.equals(other.databaseId)) {
            return "database_id";
        }
        if (!activeIntent.equals(other.activeIntent)) {
            return "active_intent";
        }
        if (epoch != other.epoch) {
            return "epoch";
        }
        if (!grant.operationId().equals(other.grant.operationId())) {
            return "grant.operation_id";
        }
        if (grant.order() != other.grant.order()) {
            return "grant.order";
        }
        if (!grant.owner().nodeId().equals(other.grant.owner().nodeId())) {
            return "grant.owner.node_id";
        }
        if (grant.owner().generation() != other.grant.owner().generation()) {
            return "grant.owner.generation";
        }
        if (endpointRevision != other.endpointRevision) {
            return "endpoint_revision";
        }
        if (!qwpOrigin.equals(other.qwpOrigin)) {
            return "qwp_origin";
        }
        if (!tlsIdentity.equals(other.tlsIdentity)) {
            return "tls_identity";
        }
        return null;
    }

    public ManagedGrantRef grant() {
        return grant;
    }

    @Override
    public int hashCode() {
        return Objects.hash(
                scope,
                databaseId,
                activeIntent,
                Long.valueOf(epoch),
                grant,
                Long.valueOf(endpointRevision),
                qwpOrigin,
                tlsIdentity
        );
    }

    public String parsedHost() {
        return parsedHost;
    }

    public String parsedPath() {
        return parsedPath;
    }

    public int parsedPort() {
        return parsedPort;
    }

    public String qwpOrigin() {
        return qwpOrigin;
    }

    public ManagedScope scope() {
        return scope;
    }

    public String tlsIdentity() {
        return tlsIdentity;
    }

    public Map<String, Object> toJsonMap() {
        Map<String, Object> m = new LinkedHashMap<String, Object>(8);
        m.put("active_intent", activeIntent.toJsonMap());
        m.put("database_id", databaseId);
        m.put("endpoint_revision", Long.toUnsignedString(endpointRevision));
        m.put("epoch", Long.toUnsignedString(epoch));
        m.put("grant", grant.toJsonMap());
        m.put("qwp_origin", qwpOrigin);
        m.put("scope", scope.toJsonMap());
        m.put("tls_identity", tlsIdentity);
        return m;
    }

    @Override
    public String toString() {
        return "ManagedBinding{databaseId='" + databaseId
                + "', epoch=" + Long.toUnsignedString(epoch)
                + ", grantOrder=" + Long.toUnsignedString(grant.order())
                + ", owner=" + grant.owner()
                + ", endpointRevision=" + Long.toUnsignedString(endpointRevision)
                + ", qwpOrigin='" + qwpOrigin
                + "', tlsIdentity='" + tlsIdentity + "'}";
    }
}
