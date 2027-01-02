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

import javax.net.ssl.SSLContext;
import java.net.URI;
import java.net.URISyntaxException;
import java.security.PrivateKey;
import java.security.cert.X509Certificate;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.Objects;

/**
 * Authority trust manifest and configuration for {@link CoordinatorDiscoveryClient}.
 *
 * <p>Enforces A5 / Wave-T security bounds:
 * <ul>
 *   <li>Only configured {@code wss://} coordinator endpoints are accepted (no plaintext {@code ws://},
 *       no redirects, no reply-supplied coordinator destinations).</li>
 *   <li>Every endpoint carries an explicit expected TLS server identity verified via SAN matching.</li>
 *   <li>Defaults to server-authenticated one-way TLS 1.3; supports optional mTLS with live PEM
 *       reload when {@code discovery_tls_cert}/{@code discovery_tls_key} are provided.</li>
 *   <li>HTTP header buffer capacity is &ge; 16 KiB; outbound request frames are capped at 16 KiB;
 *       inbound discovery reply/watch frames are capped at 64 KiB ({@link #MAX_REPLY_FRAME_BYTES}).</li>
 *   <li>Default watch silence stale threshold is 30,000 ms (diagnostic only; unaffected by WS Ping/Pong).</li>
 * </ul>
 */
public final class CoordinatorDiscoveryConfig {

    public static final long DEFAULT_STALE_THRESHOLD_MILLIS = 30_000L;
    public static final int MAX_REPLY_FRAME_BYTES = ManagedDiscoveryClient.MAX_DISCOVERY_REPLY_BYTES;
    public static final int MAX_REQUEST_FRAME_BYTES = StrictMc1Json.MAX_WIRE_JSON_BYTES;
    public static final int MAX_WIRE_FRAME_BYTES = MAX_REPLY_FRAME_BYTES;
    public static final int MIN_HTTP_HEADER_BYTES = ManagedBinding.MIN_HTTP_HEADER_CAPACITY_BYTES;
    public static final String UNBOUND_STORAGE_NAMESPACE =
            "sha256:0000000000000000000000000000000000000000000000000000000000000000";

    private final DiscoveryConnectConfig connectConfig;
    private final List<CoordinatorEndpoint> endpoints;
    private final String expectedAuthorityId;
    private final String expectedCluster;
    private final String expectedDatabaseId;
    private final String expectedStorageNamespace;
    private final int maxFrameBytes;
    private final int maxHttpHeaderBytes;
    private final long staleThresholdMillis;
    private final TlsMaterial tlsMaterial;
    private final String tlsRootsPath;

    private CoordinatorDiscoveryConfig(Builder builder) {
        if (builder.endpoints.isEmpty()) {
            throw new IllegalArgumentException("at least one wss:// coordinator endpoint is required");
        }
        if (builder.sslContext == null) {
            throw new IllegalArgumentException("TLS SSLContext is required");
        }
        if (builder.maxHttpHeaderBytes < MIN_HTTP_HEADER_BYTES) {
            throw new IllegalArgumentException(
                    "maxHttpHeaderBytes must be >= " + MIN_HTTP_HEADER_BYTES + ", got " + builder.maxHttpHeaderBytes
            );
        }
        if (builder.maxFrameBytes < 1024 || builder.maxFrameBytes > 1024 * 1024) {
            throw new IllegalArgumentException("maxFrameBytes out of bounds: " + builder.maxFrameBytes);
        }
        if (builder.staleThresholdMillis <= 0L) {
            throw new IllegalArgumentException("staleThresholdMillis must be > 0");
        }
        this.expectedAuthorityId = builder.expectedAuthorityId == null
                ? null
                : StrictMc1Json.validateLowerUuid(builder.expectedAuthorityId, "expectedAuthorityId");
        this.expectedCluster = builder.expectedCluster == null
                ? null
                : StrictMc1Json.validateClusterName(builder.expectedCluster, "expectedCluster");
        this.expectedStorageNamespace = builder.expectedStorageNamespace == null
                ? null
                : StrictMc1Json.validateStorageNamespace(builder.expectedStorageNamespace, "expectedStorageNamespace");
        this.expectedDatabaseId = builder.expectedDatabaseId == null
                ? null
                : StrictMc1Json.validateDataId(builder.expectedDatabaseId, "expectedDatabaseId");
        this.endpoints = Collections.unmodifiableList(new ArrayList<CoordinatorEndpoint>(builder.endpoints));
        if (builder.clientIdentity != null) {
            if (builder.clientIdentity.isEmpty() || !StrictMc1Json.isPrintableAsciiNoWs(builder.clientIdentity)) {
                throw new IllegalArgumentException("clientIdentity must be non-empty printable ASCII without whitespace");
            }
        }
        this.connectConfig = builder.connectConfig;
        this.tlsMaterial = builder.tlsMaterial != null
                ? builder.tlsMaterial
                : new TlsMaterial(builder.sslContext, builder.clientIdentity, null, null, null);
        this.tlsRootsPath = builder.tlsRootsPath;
        this.maxHttpHeaderBytes = builder.maxHttpHeaderBytes;
        this.maxFrameBytes = builder.maxFrameBytes;
        this.staleThresholdMillis = builder.staleThresholdMillis;
    }

    /**
     * Starts a config around a caller-supplied {@code sslContext} with optional scope pins
     * (all scope pins default to unpinned / learned-on-first-verified-reply).
     */
    public static Builder builder(SSLContext sslContext) {
        return new Builder(sslContext);
    }

    /**
     * Starts a config around a caller-supplied {@code sslContext}, optionally pinned to {@code scope}.
     */
    public static Builder builder(ManagedScope scope, SSLContext sslContext) {
        Builder b = new Builder(sslContext);
        if (scope != null) {
            b.expectedAuthorityId(scope.authorityId())
                    .expectedCluster(scope.cluster())
                    .expectedStorageNamespace(scope.storageNamespace());
        }
        return b;
    }

    /**
     * Parses a discovery-only {@code wss::discovery=...;} connect string (bounded at
     * {@link DiscoveryConnectConfig#MAX_CONNECT_STRING_BYTES} UTF-8 bytes), builds the one-way
     * TLS 1.3 or optional mTLS {@link SSLContext} (verifying PEM files and single-SAN auto-identity
     * when mTLS is configured), and returns a verified {@link CoordinatorDiscoveryConfig}.
     *
     * <p>Recognized QWP data-plane keys fail closed with
     * {@link ManagedDiscoveryConfigException.ErrorKind#DATA_PLANE_KEY_NOT_ALLOWED}; to extract a
     * discovery config from a unified QWP connect string, parse it via
     * {@link DiscoveryConnectConfig#parseUnified(CharSequence)} and pass the result to
     * {@link #fromConnectString(DiscoveryConnectConfig, String, String)}.
     */
    public static CoordinatorDiscoveryConfig fromConnectString(CharSequence connectString) {
        return fromConnectString(DiscoveryConnectConfig.parse(connectString), null, null);
    }

    /**
     * Parses a {@code wss::discovery=...;} connect string with optional pinned
     * {@code storageNamespace} and {@code expectedDatabaseId}.
     */
    public static CoordinatorDiscoveryConfig fromConnectString(
            CharSequence connectString,
            String storageNamespace,
            String expectedDatabaseId
    ) {
        return fromConnectString(DiscoveryConnectConfig.parse(connectString), storageNamespace, expectedDatabaseId);
    }

    /**
     * Builds a verified TLS 1.3 {@link CoordinatorDiscoveryConfig} from an already-parsed
     * {@link DiscoveryConnectConfig}.
     */
    public static CoordinatorDiscoveryConfig fromConnectString(
            DiscoveryConnectConfig parsed,
            String storageNamespace,
            String expectedDatabaseId
    ) {
        if (parsed == null) {
            throw new ManagedDiscoveryConfigException(
                    ManagedDiscoveryConfigException.ErrorKind.EMPTY,
                    "discovery connect config cannot be null"
            );
        }
        TlsMaterial tlsMaterial = TlsMaterial.load(parsed, null);

        Builder b = builder(tlsMaterial.sslContext)
                .clientIdentity(tlsMaterial.clientIdentity)
                .tlsMaterial(tlsMaterial)
                .staleThresholdMillis(parsed.effectiveStaleAfterMs())
                .connectConfig(parsed)
                .tlsRootsPath(parsed.effectiveDiscoveryTlsRoots());
        if (parsed.discoveryAuthority() != null) {
            b.expectedAuthorityId(parsed.discoveryAuthority());
        }
        if (parsed.discoveryCluster() != null) {
            b.expectedCluster(parsed.discoveryCluster());
        }
        if (storageNamespace != null) {
            b.expectedStorageNamespace(storageNamespace);
        }
        if (expectedDatabaseId != null) {
            b.expectedDatabaseId(expectedDatabaseId);
        }
        List<DiscoveryConnectConfig.HostPort> addrs = parsed.discoveryAddrs();
        for (int i = 0, n = addrs.size(); i < n; i++) {
            DiscoveryConnectConfig.HostPort hp = addrs.get(i);
            String host = hp.host();
            String authorityHost = host.indexOf(':') >= 0 ? ("[" + host + "]") : host;
            try {
                b.addEndpoint(CoordinatorEndpoint.parse("wss://" + authorityHost + ":" + hp.port() + "/v1/discovery", host));
            } catch (IllegalArgumentException e) {
                throw new IllegalArgumentException(
                        "entry " + (i + 1) + " of discovery: the last part of a name with dots must start with a letter");
            }
        }
        return b.build();
    }

    public String clientIdentity() {
        return tlsMaterial.clientIdentity;
    }

    public DiscoveryConnectConfig connectConfig() {
        return connectConfig;
    }

    public List<CoordinatorEndpoint> endpoints() {
        return endpoints;
    }

    public String expectedAuthorityId() {
        return expectedAuthorityId;
    }

    public String expectedCluster() {
        return expectedCluster;
    }

    public String expectedDatabaseId() {
        return expectedDatabaseId;
    }

    public String expectedStorageNamespace() {
        return expectedStorageNamespace;
    }

    public boolean isStorageNamespacePinned() {
        return expectedStorageNamespace != null;
    }

    public int maxFrameBytes() {
        return maxFrameBytes;
    }

    public int maxHttpHeaderBytes() {
        return maxHttpHeaderBytes;
    }

    public SSLContext sslContext() {
        return tlsMaterial.sslContext;
    }

    public long staleThresholdMillis() {
        return staleThresholdMillis;
    }

    public String tlsRootsPath() {
        return tlsRootsPath;
    }

    TlsMaterial tlsMaterial() {
        return tlsMaterial;
    }

    public static final class Builder {
        private final List<CoordinatorEndpoint> endpoints = new ArrayList<CoordinatorEndpoint>();
        private final SSLContext sslContext;
        private String clientIdentity;
        private DiscoveryConnectConfig connectConfig;
        private String expectedAuthorityId;
        private String expectedCluster;
        private String expectedDatabaseId;
        private String expectedStorageNamespace;
        private int maxFrameBytes = MAX_REPLY_FRAME_BYTES;
        private int maxHttpHeaderBytes = MIN_HTTP_HEADER_BYTES;
        private long staleThresholdMillis = DEFAULT_STALE_THRESHOLD_MILLIS;
        private TlsMaterial tlsMaterial;
        private String tlsRootsPath;

        private Builder(SSLContext sslContext) {
            this.sslContext = sslContext;
        }

        public Builder addEndpoint(CoordinatorEndpoint endpoint) {
            if (endpoint == null) {
                throw new IllegalArgumentException("endpoint cannot be null");
            }
            this.endpoints.add(endpoint);
            return this;
        }

        public Builder addEndpoint(String wssOrigin) {
            return addEndpoint(wssOrigin, null);
        }

        public Builder addEndpoint(String wssOrigin, String expectedTlsSan) {
            try {
                return addEndpoint(CoordinatorEndpoint.parse(wssOrigin, expectedTlsSan));
            } catch (IllegalArgumentException e) {
                throw new IllegalArgumentException("endpoint " + (endpoints.size() + 1) + ": " + e.getMessage());
            }
        }

        public CoordinatorDiscoveryConfig build() {
            return new CoordinatorDiscoveryConfig(this);
        }

        public Builder clientIdentity(String clientIdentity) {
            this.clientIdentity = clientIdentity;
            return this;
        }

        public Builder expectedAuthorityId(String expectedAuthorityId) {
            this.expectedAuthorityId = expectedAuthorityId;
            return this;
        }

        public Builder expectedCluster(String expectedCluster) {
            this.expectedCluster = expectedCluster;
            return this;
        }

        public Builder expectedDatabaseId(String expectedDatabaseId) {
            this.expectedDatabaseId = expectedDatabaseId;
            return this;
        }

        public Builder expectedStorageNamespace(String expectedStorageNamespace) {
            this.expectedStorageNamespace = expectedStorageNamespace;
            return this;
        }

        public Builder maxFrameBytes(int maxFrameBytes) {
            this.maxFrameBytes = maxFrameBytes;
            return this;
        }

        public Builder maxHttpHeaderBytes(int maxHttpHeaderBytes) {
            this.maxHttpHeaderBytes = maxHttpHeaderBytes;
            return this;
        }

        public Builder staleThresholdMillis(long staleThresholdMillis) {
            this.staleThresholdMillis = staleThresholdMillis;
            return this;
        }

        Builder connectConfig(DiscoveryConnectConfig connectConfig) {
            this.connectConfig = connectConfig;
            return this;
        }

        Builder tlsMaterial(TlsMaterial tlsMaterial) {
            this.tlsMaterial = tlsMaterial;
            return this;
        }

        Builder tlsRootsPath(String tlsRootsPath) {
            this.tlsRootsPath = tlsRootsPath;
            return this;
        }
    }

    /**
     * One configured coordinator {@code wss://} endpoint with explicit expected TLS SAN identity.
     */
    public static final class CoordinatorEndpoint {
        private final String expectedTlsSan;
        private final String host;
        private final String hostHeader;
        private final String path;
        private final int port;

        private CoordinatorEndpoint(String host, int port, String path, String expectedTlsSan) {
            this.host = host;
            this.port = port;
            this.path = path;
            this.expectedTlsSan = expectedTlsSan;
            String authorityHost = (host.indexOf(':') >= 0 && !host.startsWith("[")) ? ("[" + host + "]") : host;
            this.hostHeader = port == 443 ? authorityHost : (authorityHost + ":" + port);
        }

        public static CoordinatorEndpoint parse(String wssOrigin, String expectedTlsSanOverride) {
            if (wssOrigin == null || wssOrigin.isEmpty() || !StrictMc1Json.isPrintableAsciiNoWs(wssOrigin)) {
                throw new IllegalArgumentException("coordinator endpoint must be a non-empty wss:// URI in printable ASCII without whitespace");
            }
            URI uri;
            try {
                uri = new URI(wssOrigin);
            } catch (URISyntaxException e) {
                throw new IllegalArgumentException("invalid coordinator endpoint URI");
            }
            if (!"wss".equals(uri.getScheme())) {
                throw new IllegalArgumentException("coordinator endpoint MUST use wss:// scheme");
            }
            if (uri.getRawUserInfo() != null) {
                throw new IllegalArgumentException("coordinator endpoint must not contain userinfo");
            }
            if (uri.getRawFragment() != null) {
                throw new IllegalArgumentException("coordinator endpoint must not contain fragment");
            }
            String rawHost = uri.getHost();
            if (rawHost == null || rawHost.isEmpty()) {
                throw new IllegalArgumentException(
                        "coordinator endpoint has no valid host and port: it takes wss://host or wss://host:port;"
                                + " a host is an IPv4 address, an IPv6 address in brackets or a name; a name takes letters, digits,"
                                + " '-' and '.', no part before a dot is empty, no part starts or ends with '-',"
                                + " and the last part of a name with dots starts with a letter; a port is a number from 1 to 65535"
                );
            }
            String host = (rawHost.startsWith("[") && rawHost.endsWith("]") && rawHost.length() > 2)
                    ? rawHost.substring(1, rawHost.length() - 1)
                    : rawHost;
            int port = uri.getPort();
            if (port < 0) {
                port = 443;
            }
            if (port < 1 || port > 65_535) {
                throw new IllegalArgumentException("coordinator endpoint port out of range: " + port);
            }
            String path = uri.getRawPath();
            if (path == null || path.isEmpty()) {
                path = "/v1/discovery";
            }
            if (uri.getRawQuery() != null && !uri.getRawQuery().isEmpty()) {
                path = path + "?" + uri.getRawQuery();
            }
            String san = expectedTlsSanOverride != null ? expectedTlsSanOverride : host;
            if (san.startsWith("[") && san.endsWith("]") && san.length() > 2) {
                san = san.substring(1, san.length() - 1);
            }
            if (san.isEmpty() || !StrictMc1Json.isPrintableAsciiNoWs(san)) {
                throw new IllegalArgumentException("expectedTlsSan must be non-empty printable ASCII without whitespace");
            }
            return new CoordinatorEndpoint(host, port, path, san);
        }

        @Override
        public boolean equals(Object o) {
            if (this == o) {
                return true;
            }
            if (!(o instanceof CoordinatorEndpoint)) {
                return false;
            }
            CoordinatorEndpoint that = (CoordinatorEndpoint) o;
            return port == that.port
                    && host.equals(that.host)
                    && path.equals(that.path)
                    && expectedTlsSan.equals(that.expectedTlsSan);
        }

        public String expectedTlsSan() {
            return expectedTlsSan;
        }

        @Override
        public int hashCode() {
            return Objects.hash(host, Integer.valueOf(port), path, expectedTlsSan);
        }

        public String host() {
            return host;
        }

        public String hostHeader() {
            return hostHeader;
        }

        public String path() {
            return path;
        }

        public int port() {
            return port;
        }

        @Override
        public String toString() {
            return "wss://" + hostHeader + path + " (san=" + expectedTlsSan + ')';
        }
    }

    /**
     * TLS context and optional client identity (null in one-way TLS mode). Loaded atomically from
     * configured PEM files so rotated certificates and roots take effect without restarting.
     */
    static final class TlsMaterial {
        final String clientIdentity; // nullable in one-way TLS mode
        final SSLContext sslContext;
        private final byte[] certPem;
        private final byte[] keyPem;
        private final byte[] rootsPem;

        private TlsMaterial(SSLContext sslContext, String clientIdentity, byte[] rootsPem, byte[] certPem, byte[] keyPem) {
            this.sslContext = sslContext;
            this.clientIdentity = clientIdentity;
            this.rootsPem = rootsPem;
            this.certPem = certPem;
            this.keyPem = keyPem;
        }

        /**
         * Reads any configured PEM files in {@code files}. Returns {@code current} unchanged when
         * all configured files have identical bytes (preserving TLS session resumption) or when no
         * PEM files are configured (one-way TLS with JVM default trust roots).
         */
        static TlsMaterial load(DiscoveryConnectConfig files, TlsMaterial current) {
            boolean isKnownPath = current != null;
            String rootsPath = files.effectiveDiscoveryTlsRoots();
            String rootsKeyName = files.discoveryTlsRoots() != null ? "discovery_tls_roots" : "tls_roots";
            boolean usesMtls = files.usesMtls();

            if (rootsPath == null && !usesMtls) {
                if (current != null && current.rootsPem == null && current.certPem == null && current.keyPem == null) {
                    return current;
                }
                return new TlsMaterial(
                        LeafCertificateIdentity.buildOneWayTlsSslContext(null),
                        null,
                        null,
                        null,
                        null
                );
            }

            byte[] rootsPem = rootsPath == null
                    ? null
                    : LeafCertificateIdentity.readFileBytes(
                    rootsPath,
                    rootsKeyName,
                    ManagedDiscoveryConfigException.ErrorKind.CERT_LOAD_FAILED,
                    isKnownPath
            );
            byte[] certPem = !usesMtls
                    ? null
                    : LeafCertificateIdentity.readFileBytes(
                    files.discoveryTlsCert(),
                    "discovery_tls_cert",
                    ManagedDiscoveryConfigException.ErrorKind.CERT_LOAD_FAILED,
                    isKnownPath
            );
            byte[] keyPem = !usesMtls
                    ? null
                    : LeafCertificateIdentity.readFileBytes(
                    files.discoveryTlsKey(),
                    "discovery_tls_key",
                    ManagedDiscoveryConfigException.ErrorKind.KEY_LOAD_FAILED,
                    isKnownPath
            );

            if (current != null
                    && Arrays.equals(current.rootsPem, rootsPem)
                    && Arrays.equals(current.certPem, certPem)
                    && Arrays.equals(current.keyPem, keyPem)) {
                return current;
            }

            List<X509Certificate> roots = rootsPem == null
                    ? null
                    : LeafCertificateIdentity.parsePemCertificates(rootsPem, rootsPath, rootsKeyName);
            List<X509Certificate> clientChain = certPem == null
                    ? null
                    : LeafCertificateIdentity.parsePemCertificates(certPem, files.discoveryTlsCert(), "discovery_tls_cert");
            String clientIdentity = clientChain == null
                    ? null
                    : LeafCertificateIdentity.extractFromCertificate(clientChain.get(0))
                    .resolveIdentity(files.discoveryIdentity());
            PrivateKey privateKey = keyPem == null
                    ? null
                    : LeafCertificateIdentity.parsePemPrivateKey(keyPem, files.discoveryTlsKey());

            return new TlsMaterial(
                    LeafCertificateIdentity.buildTlsSslContext(roots, clientChain, privateKey),
                    clientIdentity,
                    rootsPem,
                    certPem,
                    keyPem
            );
        }
    }
}
