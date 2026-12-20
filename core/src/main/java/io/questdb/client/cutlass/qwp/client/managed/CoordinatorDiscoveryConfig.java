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
import java.util.Collections;
import java.util.List;
import java.util.Objects;

/**
 * Authority trust manifest and configuration for {@link CoordinatorDiscoveryClient}.
 *
 * <p>Enforces A5 security bounds:
 * <ul>
 *   <li>Only configured {@code wss://} coordinator endpoints are accepted (no plaintext {@code ws://},
 *       no redirects, no reply-supplied coordinator destinations).</li>
 *   <li>Every endpoint carries an explicit expected TLS server identity verified via SAN matching.</li>
 *   <li>HTTP header buffer capacity is &ge; 16 KiB; wire JSON frames are bounded to 16 KiB.</li>
 *   <li>Default watch silence stale threshold is 30,000 ms (diagnostic only; unaffected by WS Ping/Pong).</li>
 * </ul>
 */
public final class CoordinatorDiscoveryConfig {

    public static final long DEFAULT_STALE_THRESHOLD_MILLIS = 30_000L;
    public static final int MAX_WIRE_FRAME_BYTES = StrictMc1Json.MAX_WIRE_JSON_BYTES;
    public static final int MIN_HTTP_HEADER_BYTES = ManagedBinding.MIN_HTTP_HEADER_CAPACITY_BYTES;
    /**
     * Unbound {@code storage_namespace} sentinel used when constructing a discovery config solely
     * from a symmetric {@code wss::} connect string without an explicit {@code storage_namespace}
     * pin (matches the 64-zero {@code sha256:} digest format).
     */
    public static final String UNBOUND_STORAGE_NAMESPACE =
            "sha256:0000000000000000000000000000000000000000000000000000000000000000";

    private final String clientIdentity;
    private final DiscoveryConnectConfig connectConfig;
    private final List<CoordinatorEndpoint> endpoints;
    private final String expectedDatabaseId;
    private final int maxFrameBytes;
    private final int maxHttpHeaderBytes;
    private final ManagedScope scope;
    private final SSLContext sslContext;
    private final long staleThresholdMillis;
    private final boolean storageNamespacePinned;
    private final String tlsRootsPath;

    private CoordinatorDiscoveryConfig(Builder builder) {
        if (builder.scope == null) {
            throw new IllegalArgumentException("scope is required");
        }
        if (builder.endpoints.isEmpty()) {
            throw new IllegalArgumentException("at least one wss:// coordinator endpoint is required");
        }
        if (builder.sslContext == null) {
            throw new IllegalArgumentException("mTLS SSLContext is required");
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
        this.scope = builder.scope;
        this.expectedDatabaseId = builder.expectedDatabaseId == null
                ? null
                : StrictMc1Json.validateDataId(builder.expectedDatabaseId, "expectedDatabaseId");
        this.endpoints = Collections.unmodifiableList(new ArrayList<CoordinatorEndpoint>(builder.endpoints));
        this.sslContext = builder.sslContext;
        if (builder.clientIdentity != null) {
            if (builder.clientIdentity.isEmpty() || !StrictMc1Json.isPrintableAsciiNoWs(builder.clientIdentity)) {
                throw new IllegalArgumentException("clientIdentity must be non-empty printable ASCII without whitespace");
            }
        }
        this.clientIdentity = builder.clientIdentity;
        this.connectConfig = builder.connectConfig;
        this.tlsRootsPath = builder.tlsRootsPath;
        this.storageNamespacePinned = builder.storageNamespacePinned;
        this.maxHttpHeaderBytes = builder.maxHttpHeaderBytes;
        this.maxFrameBytes = builder.maxFrameBytes;
        this.staleThresholdMillis = builder.staleThresholdMillis;
    }

    public static Builder builder(ManagedScope scope, SSLContext sslContext) {
        return new Builder(scope, sslContext);
    }

    /**
     * Parses a symmetric {@code wss::} discovery connect string (matching
     * {@code managed_types::DiscoveryConnectConfig}), loads the configured PEM roots,
     * client certificate chain, and private key, extracts or validates the leaf certificate's
     * single DNS/URI SAN as {@code X-QuestDB-Identity} (failing closed on 0 SANs, &gt; 1 SANs
     * without explicit {@code identity=<san>;}, or mismatched explicit {@code identity}), and
     * builds a verified TLS 1.3 mTLS {@link CoordinatorDiscoveryConfig}.
     */
    public static CoordinatorDiscoveryConfig fromConnectString(CharSequence connectString) {
        return fromConnectString(DiscoveryConnectConfig.parse(connectString), null, null);
    }

    /**
     * Parses a symmetric {@code wss::} discovery connect string with optional pinned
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
     * Builds a verified TLS 1.3 mTLS {@link CoordinatorDiscoveryConfig} from an already-parsed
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
        List<X509Certificate> roots = LeafCertificateIdentity.loadCertificateChain(parsed.tlsRoots(), "tls_roots");
        List<X509Certificate> clientChain = LeafCertificateIdentity.loadCertificateChain(parsed.tlsCert(), "tls_cert");
        LeafCertificateIdentity leafIdentity = LeafCertificateIdentity.extractFromCertificate(clientChain.get(0));
        String resolvedIdentity = leafIdentity.resolveIdentity(parsed.identity());
        PrivateKey privateKey = LeafCertificateIdentity.loadPrivateKey(parsed.tlsKey());
        SSLContext sslContext = LeafCertificateIdentity.buildMtlsSslContext(roots, clientChain, privateKey);

        boolean pinned = storageNamespace != null;
        String effectiveNs = pinned ? storageNamespace : UNBOUND_STORAGE_NAMESPACE;
        ManagedScope scope = new ManagedScope(parsed.authority(), parsed.cluster(), effectiveNs);

        Builder b = builder(scope, sslContext)
                .clientIdentity(resolvedIdentity)
                .staleThresholdMillis(parsed.effectiveStaleAfterMs())
                .connectConfig(parsed)
                .tlsRootsPath(parsed.tlsRoots())
                .storageNamespacePinned(pinned);
        if (expectedDatabaseId != null) {
            b.expectedDatabaseId(expectedDatabaseId);
        }
        List<DiscoveryConnectConfig.HostPort> addrs = parsed.addrs();
        for (int i = 0, n = addrs.size(); i < n; i++) {
            DiscoveryConnectConfig.HostPort hp = addrs.get(i);
            String host = hp.host();
            String authorityHost = host.indexOf(':') >= 0 ? ("[" + host + "]") : host;
            b.addEndpoint(CoordinatorEndpoint.parse("wss://" + authorityHost + ":" + hp.port() + "/v1/discovery", host));
        }
        return b.build();
    }

    public String clientIdentity() {
        return clientIdentity;
    }

    public DiscoveryConnectConfig connectConfig() {
        return connectConfig;
    }

    public boolean isStorageNamespacePinned() {
        return storageNamespacePinned;
    }

    public String tlsRootsPath() {
        return tlsRootsPath;
    }

    public List<CoordinatorEndpoint> endpoints() {
        return endpoints;
    }

    public String expectedDatabaseId() {
        return expectedDatabaseId;
    }

    public int maxFrameBytes() {
        return maxFrameBytes;
    }

    public int maxHttpHeaderBytes() {
        return maxHttpHeaderBytes;
    }

    public ManagedScope scope() {
        return scope;
    }

    public SSLContext sslContext() {
        return sslContext;
    }

    public long staleThresholdMillis() {
        return staleThresholdMillis;
    }

    public static final class Builder {
        private final List<CoordinatorEndpoint> endpoints = new ArrayList<CoordinatorEndpoint>();
        private final ManagedScope scope;
        private final SSLContext sslContext;
        private String clientIdentity;
        private DiscoveryConnectConfig connectConfig;
        private String expectedDatabaseId;
        private int maxFrameBytes = MAX_WIRE_FRAME_BYTES;
        private int maxHttpHeaderBytes = MIN_HTTP_HEADER_BYTES;
        private long staleThresholdMillis = DEFAULT_STALE_THRESHOLD_MILLIS;
        private boolean storageNamespacePinned = true;
        private String tlsRootsPath;

        private Builder(ManagedScope scope, SSLContext sslContext) {
            this.scope = scope;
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
            return addEndpoint(CoordinatorEndpoint.parse(wssOrigin, null));
        }

        public Builder addEndpoint(String wssOrigin, String expectedTlsSan) {
            return addEndpoint(CoordinatorEndpoint.parse(wssOrigin, expectedTlsSan));
        }

        public CoordinatorDiscoveryConfig build() {
            return new CoordinatorDiscoveryConfig(this);
        }

        public Builder clientIdentity(String clientIdentity) {
            this.clientIdentity = clientIdentity;
            return this;
        }

        public Builder expectedDatabaseId(String expectedDatabaseId) {
            this.expectedDatabaseId = expectedDatabaseId;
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

        Builder storageNamespacePinned(boolean storageNamespacePinned) {
            this.storageNamespacePinned = storageNamespacePinned;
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
                throw new IllegalArgumentException("coordinator endpoint must be non-empty printable ASCII wss:// URI");
            }
            URI uri;
            try {
                uri = new URI(wssOrigin);
            } catch (URISyntaxException e) {
                throw new IllegalArgumentException("invalid coordinator endpoint URI: " + wssOrigin, e);
            }
            if (!"wss".equals(uri.getScheme())) {
                throw new IllegalArgumentException("coordinator endpoint MUST use wss:// scheme: " + wssOrigin);
            }
            if (uri.getRawUserInfo() != null) {
                throw new IllegalArgumentException("coordinator endpoint must not contain userinfo");
            }
            if (uri.getRawFragment() != null) {
                throw new IllegalArgumentException("coordinator endpoint must not contain fragment");
            }
            String rawHost = uri.getHost();
            if (rawHost == null || rawHost.isEmpty()) {
                throw new IllegalArgumentException("coordinator endpoint missing host: " + wssOrigin);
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
                throw new IllegalArgumentException("expectedTlsSan must be non-empty printable ASCII");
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
}
