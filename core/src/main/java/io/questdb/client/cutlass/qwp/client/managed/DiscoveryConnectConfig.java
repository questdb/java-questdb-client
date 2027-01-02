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

import io.questdb.client.QuestDBBuilder;
import io.questdb.client.Sender;
import io.questdb.client.cutlass.line.LineSenderException;
import io.questdb.client.cutlass.qwp.client.QwpQueryClient;
import io.questdb.client.cutlass.qwp.client.managed.ManagedDiscoveryConfigException.ErrorKind;
import io.questdb.client.impl.ConfigSchema;
import io.questdb.client.impl.ConfigString;
import io.questdb.client.impl.ConfigView;

import java.net.Inet6Address;
import java.net.InetAddress;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.TreeMap;

/**
 * Strict parser for the unified {@code wss::discovery=...;} QWP topology discovery connect string,
 * matching {@code managed_types::QwpDiscoveryConnectConfig}
 * ({@code docs/qwp-topology-discovery-design.md} §7.1):
 * <pre>
 * wss::discovery=coord-1:9093,coord-2:9093,coord-3:9093;[discovery_cluster=prod;][discovery_authority=&lt;uuid&gt;;][discovery_tls_roots=/etc/qdb/disc-ca.pem;][discovery_tls_cert=/etc/qdb/client.pem;discovery_tls_key=/etc/qdb/client.key;[discovery_identity=&lt;san&gt;;]][discovery_stale_after_ms=30000;][tls_roots=/etc/qdb/qdb-ca.pem;][tls_verify=on;][target=any|primary|replica;][zone=eu-west-1a;][zone_policy=prefer|strict;]
 * </pre>
 *
 * <p>Explicit opt-in via {@code discovery=} (mutually exclusive with static {@code addr=}),
 * defaulting to server-authenticated one-way TLS 1.3 with optional mTLS.
 */
public final class DiscoveryConnectConfig {

    public static final String CONNECT_KEY = ManagedDiscoveryClient.CONNECT_KEY;
    public static final String CONNECT_SCHEME = ManagedDiscoveryClient.CONNECT_SCHEME;
    public static final long DEFAULT_STALE_AFTER_MS = 30_000L;
    public static final String DEFAULT_TARGET = "any";
    public static final String DEFAULT_ZONE_POLICY = "prefer";
    public static final int MAX_CLUSTER_BYTES = 256;
    /** Maximum UTF-8 byte length for standalone discovery-only connect strings (4 KiB). */
    public static final int MAX_CONNECT_STRING_BYTES = 4_096;
    /** Maximum UTF-8 byte length for unified QWP connect strings combining discovery and data-plane keys (16 KiB). */
    public static final int MAX_UNIFIED_CONNECT_STRING_BYTES = 16_384;
    public static final int MAX_COORDINATOR_ADDRS = 16;
    public static final int MAX_FILE_PATH_BYTES = 1_024;
    /** Maximum X.509 SAN / discovery_identity byte length (matches LeafCertificateIdentity.MAX_SAN_LENGTH and Rust MAX_SAN_LEN). */
    public static final int MAX_IDENTITY_BYTES = 1_028;
    public static final long MAX_STALE_AFTER_MS = 3_600_000L;
    public static final int MAX_ZONE_BYTES = 64;

    private static final String[] DISCOVERY_AUX_KEYS = {
            "discovery_cluster",
            "discovery_authority",
            "discovery_tls_roots",
            "discovery_tls_cert",
            "discovery_tls_key",
            "discovery_identity",
            "discovery_stale_after_ms"
    };

    private static final Set<String> DISCOVERY_ALL_KEYS = Collections.unmodifiableSet(new HashSet<String>(Arrays.asList(
            CONNECT_KEY,
            "discovery_cluster",
            "discovery_authority",
            "discovery_tls_roots",
            "discovery_tls_cert",
            "discovery_tls_key",
            "discovery_identity",
            "discovery_stale_after_ms",
            "tls_roots",
            "tls_verify",
            "target",
            "zone",
            "zone_policy"
    )));

    /**
     * The longest option name of this client. A key in hex has 64 characters or more and can pass for a name.
     */
    private static final int MAX_SHOWN_NAME_LENGTH = 45;

    private final List<HostPort> discoveryAddrs;
    private final String discoveryAuthority;
    private final String discoveryCluster;
    private final String discoveryIdentity;
    private final Long discoveryStaleAfterMs;
    private final String discoveryTlsCert;
    private final String discoveryTlsKey;
    private final String discoveryTlsRoots;
    private final String target;
    private final String tlsRoots;
    private final String zone;
    private final String zonePolicy;

    private DiscoveryConnectConfig(
            List<HostPort> discoveryAddrs,
            String discoveryCluster,
            String discoveryAuthority,
            String discoveryTlsRoots,
            String discoveryTlsCert,
            String discoveryTlsKey,
            String discoveryIdentity,
            Long discoveryStaleAfterMs,
            String tlsRoots,
            String target,
            String zone,
            String zonePolicy
    ) {
        this.discoveryAddrs = Collections.unmodifiableList(discoveryAddrs);
        this.discoveryCluster = discoveryCluster;
        this.discoveryAuthority = discoveryAuthority;
        this.discoveryTlsRoots = discoveryTlsRoots;
        this.discoveryTlsCert = discoveryTlsCert;
        this.discoveryTlsKey = discoveryTlsKey;
        this.discoveryIdentity = discoveryIdentity;
        this.discoveryStaleAfterMs = discoveryStaleAfterMs;
        this.tlsRoots = tlsRoots;
        this.target = target;
        this.zone = zone;
        this.zonePolicy = zonePolicy;
    }

    /**
     * Extracts and strictly validates {@link DiscoveryConnectConfig} from a unified QWP
     * {@link ConfigString}/{@link ConfigView} (which may also carry QuestDB auth, SF, egress, and
     * pool keys, bounded at {@link #MAX_UNIFIED_CONNECT_STRING_BYTES} UTF-8 bytes). Returns
     * {@code null} when {@code discovery=} is absent (direct {@code addr=} mode), after verifying
     * that no orphaned {@code discovery_*} key is present.
     */
    public static DiscoveryConnectConfig fromConfigView(ConfigString cs, ConfigView view, boolean tls) {
        if (view == null) {
            throw new IllegalArgumentException("view cannot be null");
        }
        ConfigString effectiveCs = cs != null ? cs : view.source();
        boolean hasDiscovery = view.has(CONNECT_KEY);
        if (!hasDiscovery) {
            for (int i = 0; i < DISCOVERY_AUX_KEYS.length; i++) {
                String aux = DISCOVERY_AUX_KEYS[i];
                if (view.has(aux)) {
                    throw new ManagedDiscoveryConfigException(
                            ErrorKind.CONFLICTING_KEYS,
                            aux,
                            "key '" + aux + "' requires 'discovery=' to be configured"
                    );
                }
            }
            return null;
        }

        if (effectiveCs != null && effectiveCs.rawUtf8Bytes() > MAX_UNIFIED_CONNECT_STRING_BYTES) {
            throw new ManagedDiscoveryConfigException(
                    ErrorKind.TOO_LONG,
                    "unified discovery connect string exceeds " + MAX_UNIFIED_CONNECT_STRING_BYTES + " bytes"
            );
        }

        if (!tls) {
            String scheme = effectiveCs != null ? effectiveCs.schema() : "";
            boolean isShown = scheme != null && isValidScheme(scheme) && scheme.length() <= MAX_SHOWN_NAME_LENGTH;
            throw new ManagedDiscoveryConfigException(
                    ErrorKind.UNSUPPORTED_SCHEME,
                    isShown ? scheme : null,
                    "unsupported scheme" + (isShown ? " '" + scheme + '\'' : "")
                            + " (discovery requires '" + CONNECT_SCHEME + "::')"
            );
        }
        if (view.has("addr")) {
            throw new ManagedDiscoveryConfigException(
                    ErrorKind.CONFLICTING_KEYS,
                    "addr",
                    "keys 'addr' and 'discovery' cannot be combined"
            );
        }

        // Enforce strict no-duplicate, no-empty, no-edge-whitespace, no-control-char, no-inline-PEM
        // rules on all 13 discovery keys, plus no-control-char and no-inline-PEM on every data-plane key.
        Set<String> seenDiscoveryKeys = new HashSet<String>(16);
        if (effectiveCs != null) {
            for (int i = 0, n = effectiveCs.size(); i < n; i++) {
                String key = effectiveCs.key(i);
                String val = effectiveCs.value(i);
                if (isDiscoveryOwnedKey(key)) {
                    if (!seenDiscoveryKeys.add(key)) {
                        throw new ManagedDiscoveryConfigException(
                                ErrorKind.DUPLICATE_KEY,
                                key,
                                "duplicate key '" + key + "'"
                        );
                    }
                    if (val.isEmpty()) {
                        throw new ManagedDiscoveryConfigException(
                                ErrorKind.EMPTY_VALUE,
                                key,
                                "empty value for key '" + key + "'"
                        );
                    }
                    if (indexOfControlCharacter(val) >= 0) {
                        throw new ManagedDiscoveryConfigException(
                                ErrorKind.CONTROL_CHARACTER,
                                key,
                                "control character is forbidden in key '" + key + "'"
                        );
                    }
                    if (hasLeadingOrTrailingWhitespace(val)) {
                        throw new ManagedDiscoveryConfigException(
                                ErrorKind.INVALID_SYNTAX,
                                key,
                                "leading or trailing whitespace is forbidden in key '" + key + "'"
                        );
                    }
                    if (val.contains("-----BEGIN") || val.contains("-----END")) {
                        throw new ManagedDiscoveryConfigException(
                                ErrorKind.INLINE_SECRET_FORBIDDEN,
                                key,
                                "inline secret or PEM material is forbidden in key '" + key + "'; pass a file path"
                        );
                    }
                } else {
                    if (indexOfControlCharacter(val) >= 0) {
                        throw new ManagedDiscoveryConfigException(
                                ErrorKind.CONTROL_CHARACTER,
                                key,
                                "control character is forbidden in key '" + key + "'"
                        );
                    }
                    if (val.contains("-----BEGIN") || val.contains("-----END")) {
                        throw new ManagedDiscoveryConfigException(
                                ErrorKind.INLINE_SECRET_FORBIDDEN,
                                key,
                                "inline secret or PEM material is forbidden in key '" + key + "'; pass a file path"
                        );
                    }
                }
            }
        }

        if (view.getStr("tls_roots") == null && view.has("tls_roots_password")) {
            throw new ManagedDiscoveryConfigException(
                    ErrorKind.CONFLICTING_KEYS,
                    "tls_roots_password",
                    "tls_roots_password requires tls_roots"
            );
        }
        if (view.getStr("discovery_tls_roots") == null && view.has("tls_roots_password")) {
            throw new ManagedDiscoveryConfigException(
                    ErrorKind.CONFLICTING_KEYS,
                    "tls_roots_password",
                    "discovery_tls_roots must be set explicitly when tls_roots_password is used for a JKS/PKCS12 QuestDB trust store"
            );
        }

        return validateAndBuild(
                view.getStr(CONNECT_KEY),
                view.getStr("tls_verify"),
                view.getStr("discovery_cluster"),
                view.getStr("discovery_authority"),
                view.getStr("discovery_tls_roots"),
                view.getStr("discovery_tls_cert"),
                view.getStr("discovery_tls_key"),
                view.getStr("discovery_identity"),
                view.getStr("discovery_stale_after_ms"),
                view.getStr("tls_roots"),
                view.getStr("target"),
                view.getStr("zone"),
                view.getStr("zone_policy")
        );
    }

    /**
     * Strictly parses a standalone discovery-only {@code wss::discovery=...;} connect string
     * (bounded at {@link #MAX_CONNECT_STRING_BYTES} UTF-8 bytes), matching
     * {@code managed_types::QwpDiscoveryConnectConfig::parse} byte-for-byte.
     *
     * <p>Recognized QWP data-plane keys ({@code failover}, {@code request_durable_ack}, {@code sf_dir},
     * {@code username}, {@code password}, {@code token}, etc.) are rejected with
     * {@link ErrorKind#DATA_PLANE_KEY_NOT_ALLOWED} rather than silently ignored; use
     * {@link #parseUnified(CharSequence)} or {@code Sender.fromConfig} / {@code QwpQueryClient.fromConfig}
     * / {@code QuestDB.builder().fromConfig} for unified QWP connect strings.
     *
     * @throws ManagedDiscoveryConfigException on any syntax, bounds, scheme, secret, or key violation
     */
    public static DiscoveryConnectConfig parse(CharSequence rawSeq) {
        if (rawSeq == null || rawSeq.length() == 0) {
            throw new ManagedDiscoveryConfigException(ErrorKind.EMPTY, "connect string is empty");
        }
        if (rawSeq.length() > MAX_CONNECT_STRING_BYTES
                || ConfigString.utf8ByteLength(rawSeq) > MAX_CONNECT_STRING_BYTES) {
            throw new ManagedDiscoveryConfigException(
                    ErrorKind.TOO_LONG,
                    "connect string exceeds " + MAX_CONNECT_STRING_BYTES + " bytes"
            );
        }
        String raw = rawSeq.toString();
        int control = indexOfControlCharacter(raw);
        if (control >= 0) {
            throw new ManagedDiscoveryConfigException(
                    ErrorKind.CONTROL_CHARACTER,
                    "control character is forbidden in connect string, at position " + control
            );
        }

        int sep = raw.indexOf("::");
        if (sep < 0) {
            throw new ManagedDiscoveryConfigException(
                    ErrorKind.MISSING_SCHEME,
                    "missing '<scheme>::' prefix"
            );
        }
        String scheme = raw.substring(0, sep);
        String body = raw.substring(sep + 2);
        if (!isValidScheme(scheme)) {
            throw new ManagedDiscoveryConfigException(
                    ErrorKind.INVALID_SCHEME,
                    "invalid scheme syntax"
            );
        }
        if (body.isEmpty()) {
            throw new ManagedDiscoveryConfigException(
                    ErrorKind.INVALID_SYNTAX,
                    "malformed attribute syntax: missing attributes after '::'"
            );
        }

        Map<String, String> attrs = parseAttributes(body, sep + 2);
        if (!CONNECT_SCHEME.equals(scheme)) {
            boolean isShown = scheme.length() <= MAX_SHOWN_NAME_LENGTH;
            throw new ManagedDiscoveryConfigException(
                    ErrorKind.UNSUPPORTED_SCHEME,
                    isShown ? scheme : null,
                    "unsupported scheme" + (isShown ? " '" + scheme + '\'' : "") + " (expected '" + CONNECT_SCHEME + "')"
            );
        }

        rejectInlinePem(attrs);

        String discoveryRaw = takeRequired(attrs, CONNECT_KEY);
        if (attrs.containsKey("addr")) {
            throw new ManagedDiscoveryConfigException(
                    ErrorKind.CONFLICTING_KEYS,
                    "addr",
                    "keys 'addr' and 'discovery' cannot be combined"
            );
        }

        String tlsVerify = attrs.remove("tls_verify");
        String rawCluster = attrs.remove("discovery_cluster");
        String rawAuthority = attrs.remove("discovery_authority");
        String rawDiscRoots = attrs.remove("discovery_tls_roots");
        String rawDiscCert = attrs.remove("discovery_tls_cert");
        String rawDiscKey = attrs.remove("discovery_tls_key");
        String rawIdentity = attrs.remove("discovery_identity");
        String rawStale = attrs.remove("discovery_stale_after_ms");
        String rawTlsRoots = attrs.remove("tls_roots");
        String rawTarget = attrs.remove("target");
        String rawZone = attrs.remove("zone");
        String rawZonePolicy = attrs.remove("zone_policy");

        DiscoveryConnectConfig cfg = validateAndBuild(
                discoveryRaw,
                tlsVerify,
                rawCluster,
                rawAuthority,
                rawDiscRoots,
                rawDiscCert,
                rawDiscKey,
                rawIdentity,
                rawStale,
                rawTlsRoots,
                rawTarget,
                rawZone,
                rawZonePolicy
        );

        if (!attrs.isEmpty()) {
            String unknown = attrs.keySet().iterator().next();
            if (ConfigSchema.spec(unknown) != null) {
                throw new ManagedDiscoveryConfigException(
                        ErrorKind.DATA_PLANE_KEY_NOT_ALLOWED,
                        unknown,
                        "key '" + unknown + "' is a QWP data-plane option not allowed in a discovery-only connect string; "
                                + "pass unified connect strings to Sender.fromConfig(...), QwpQueryClient.fromConfig(...), "
                                + "or QuestDB.builder().fromConfig(...)"
                );
            }
            String hint = ConfigView.relocatedHint(unknown);
            if (hint != null) {
                throw new ManagedDiscoveryConfigException(
                        ErrorKind.UNKNOWN_KEY,
                        unknown,
                        "unknown key '" + unknown + "' " + hint
                );
            }
            throw new ManagedDiscoveryConfigException(
                    ErrorKind.UNKNOWN_KEY,
                    unknown,
                    "unknown key '" + unknown + "'"
            );
        }

        return cfg;
    }

    /**
     * Parses and validates a unified QWP {@code wss::discovery=...;} connect string — both its
     * 13 discovery keys and all recognized {@link ConfigSchema} data-plane options (ingress,
     * egress, auth/token-provider syntax, truststore, pool, and {@code lazy_connect} invariants),
     * bounded at {@link #MAX_UNIFIED_CONNECT_STRING_BYTES} UTF-8 bytes and matching
     * {@code managed_types::QwpDiscoveryConnectConfig::parse_unified} and {@code QuestDB.connect}
     * offline without disk PEM reads or optional token-provider SPI jars.
     *
     * @throws ManagedDiscoveryConfigException on any syntax, bounds, scheme, secret, unknown-key, discovery, or data-plane violation
     */
    public static DiscoveryConnectConfig parseUnified(CharSequence rawSeq) {
        if (rawSeq == null || rawSeq.length() == 0) {
            throw new ManagedDiscoveryConfigException(ErrorKind.EMPTY, "connect string is empty");
        }
        if (rawSeq.length() > MAX_UNIFIED_CONNECT_STRING_BYTES
                || ConfigString.utf8ByteLength(rawSeq) > MAX_UNIFIED_CONNECT_STRING_BYTES) {
            throw new ManagedDiscoveryConfigException(
                    ErrorKind.TOO_LONG,
                    "unified discovery connect string exceeds " + MAX_UNIFIED_CONNECT_STRING_BYTES + " bytes"
            );
        }
        String raw = rawSeq.toString();
        int control = indexOfControlCharacter(raw);
        if (control >= 0) {
            throw new ManagedDiscoveryConfigException(
                    ErrorKind.CONTROL_CHARACTER,
                    "control character is forbidden in connect string, at position " + control
            );
        }
        int sep = raw.indexOf("::");
        if (sep < 0) {
            throw new ManagedDiscoveryConfigException(
                    ErrorKind.MISSING_SCHEME,
                    "missing '<scheme>::' prefix"
            );
        }
        String scheme = raw.substring(0, sep);
        String body = raw.substring(sep + 2);
        if (!isValidScheme(scheme)) {
            throw new ManagedDiscoveryConfigException(
                    ErrorKind.INVALID_SCHEME,
                    "invalid scheme syntax"
            );
        }
        if (body.isEmpty()) {
            throw new ManagedDiscoveryConfigException(
                    ErrorKind.INVALID_SYNTAX,
                    "malformed attribute syntax: missing attributes after '::'"
            );
        }
        ConfigString cs;
        try {
            cs = ConfigString.parse(raw);
        } catch (IllegalArgumentException e) {
            throw new ManagedDiscoveryConfigException(ErrorKind.INVALID_SYNTAX, e.getMessage());
        }
        // Enforce strict lowercase [a-z][a-z0-9_]* key syntax and <= MAX_SHOWN_NAME_LENGTH redaction
        // before inspecting values or constructing ConfigView, so mixed-case or overlong tokens
        // pasted in key position can never leak into detailKey or exception messages.
        for (int i = 0, n = cs.size(); i < n; i++) {
            String key = cs.key(i);
            if (!isValidKey(key)) {
                throw new ManagedDiscoveryConfigException(
                        ErrorKind.INVALID_SYNTAX,
                        "malformed attribute syntax: attribute key must match [a-z][a-z0-9_]*"
                );
            }
            if (key.length() > MAX_SHOWN_NAME_LENGTH) {
                throw new ManagedDiscoveryConfigException(
                        ErrorKind.UNKNOWN_KEY,
                        null,
                        "unknown configuration key: <not shown, " + key.length() + " characters>"
                );
            }
        }
        // Reject inline PEM across all entries before unknown-key diagnostics so raw PEM never leaks.
        for (int i = 0, n = cs.size(); i < n; i++) {
            String key = cs.key(i);
            String val = cs.value(i);
            if (val.contains("-----BEGIN") || val.contains("-----END")) {
                String safeKey = isValidKey(key) && key.length() <= MAX_SHOWN_NAME_LENGTH ? key : null;
                throw new ManagedDiscoveryConfigException(
                        ErrorKind.INLINE_SECRET_FORBIDDEN,
                        safeKey,
                        safeKey != null
                                ? "inline secret or PEM material is forbidden in key '" + safeKey + "'; pass a file path"
                                : "inline secret or PEM material is forbidden; pass a file path"
                );
            }
        }
        ConfigView view;
        try {
            view = new ConfigView(cs);
        } catch (IllegalArgumentException e) {
            String offendingKey = null;
            for (int i = 0, n = cs.size(); i < n; i++) {
                String candidate = cs.key(i);
                if (ConfigSchema.spec(candidate) == null) {
                    offendingKey = isValidKey(candidate) && candidate.length() <= MAX_SHOWN_NAME_LENGTH
                            ? candidate : null;
                    break;
                }
            }
            throw new ManagedDiscoveryConfigException(ErrorKind.UNKNOWN_KEY, offendingKey, e.getMessage());
        }
        DiscoveryConnectConfig cfg = fromConfigView(cs, view, CONNECT_SCHEME.equals(scheme));
        if (cfg == null) {
            throw new ManagedDiscoveryConfigException(
                    ErrorKind.MISSING_REQUIRED_KEY,
                    CONNECT_KEY,
                    "missing required key '" + CONNECT_KEY + "'"
            );
        }
        validateUnifiedDataPlane(raw, cs, view);
        return cfg;
    }

    /**
     * Returns the immutable set of the 13 coordinator discovery keys owned by discovery-only
     * connect strings (enforced no-duplicate, no-empty, no-edge-whitespace in both standalone and
     * unified modes).
     */
    public static Set<String> discoveryKeyNames() {
        return DISCOVERY_ALL_KEYS;
    }

    private static void validateUnifiedDataPlane(String raw, ConfigString cs, ConfigView view) {
        try {
            QwpQueryClient.validateConfigSyntax(cs, view, true);
            Sender.LineSenderBuilder.validateWsConfigSyntax(raw);
            QuestDBBuilder.validatePoolConfig(view);
        } catch (ManagedDiscoveryConfigException e) {
            throw e;
        } catch (IllegalArgumentException | LineSenderException e) {
            throw classifyUnifiedDataPlaneError(e);
        }
    }

    private static ManagedDiscoveryConfigException classifyUnifiedDataPlaneError(RuntimeException e) {
        String msg = e.getMessage() != null ? e.getMessage() : "";
        if (msg.contains("it holds the option ")) {
            return new ManagedDiscoveryConfigException(ErrorKind.SWALLOWED_SECRET_OPTION, null, msg, e);
        }
        if (msg.contains("token_provider=azure requires azure_resource")) {
            return new ManagedDiscoveryConfigException(ErrorKind.MISSING_REQUIRED_KEY, "azure_resource", msg, e);
        }
        if (msg.contains("must be provided together")
                || msg.contains("cannot use both")
                || msg.contains("cannot be combined")
                || msg.contains("conflicting configuration")
                || msg.contains("requires tls_roots")
                || msg.contains("requires token_provider=azure")
                || msg.contains("is only valid with token_provider=azure")
                || msg.contains("failover_backoff_max_ms must be >=")
                || msg.contains("pool_min must be <=")) {
            return new ManagedDiscoveryConfigException(ErrorKind.CONFLICTING_KEYS, null, msg, e);
        }
        return new ManagedDiscoveryConfigException(ErrorKind.INVALID_DATA_PLANE_VALUE, null, msg, e);
    }

    private static DiscoveryConnectConfig validateAndBuild(
            String discoveryRaw,
            String tlsVerify,
            String rawCluster,
            String rawAuthority,
            String rawDiscRoots,
            String rawDiscCert,
            String rawDiscKey,
            String rawIdentity,
            String rawStale,
            String rawTlsRoots,
            String rawTarget,
            String rawZone,
            String rawZonePolicy
    ) {
        List<HostPort> addrs = parseUniqueAddrList(discoveryRaw);

        if (tlsVerify != null) {
            if ("unsafe_off".equals(tlsVerify)) {
                throw new ManagedDiscoveryConfigException(
                        ErrorKind.INSECURE_TLS_FORBIDDEN,
                        "tls_verify",
                        "tls_verify=unsafe_off is forbidden for discovery connections"
                );
            }
            if (!"on".equals(tlsVerify)) {
                throw new ManagedDiscoveryConfigException(
                        ErrorKind.INVALID_TLS_VERIFY,
                        "tls_verify",
                        "invalid tls_verify value (expected 'on'; 'unsafe_off' is forbidden)"
                );
            }
        }

        String cluster = rawCluster != null ? validateCluster(rawCluster) : null;

        String authority = rawAuthority != null
                ? validateStrictLowerUuid(
                rawAuthority,
                ErrorKind.INVALID_AUTHORITY,
                "invalid authority UUID (expected lower-case hex digits in groups of 8-4-4-4-12)"
        )
                : null;

        String discRoots = rawDiscRoots != null ? validateFilePath("discovery_tls_roots", rawDiscRoots) : null;
        String discCert = rawDiscCert != null ? validateFilePath("discovery_tls_cert", rawDiscCert) : null;
        String discKey = rawDiscKey != null ? validateFilePath("discovery_tls_key", rawDiscKey) : null;

        if ((discCert == null) != (discKey == null)) {
            throw new ManagedDiscoveryConfigException(
                    ErrorKind.UNPAIRED_MTLS_KEY,
                    discCert == null ? "discovery_tls_cert" : "discovery_tls_key",
                    "discovery_tls_cert and discovery_tls_key must be provided together"
            );
        }

        String identity = rawIdentity != null ? validateIdentity(rawIdentity) : null;
        if (identity != null && discCert == null) {
            throw new ManagedDiscoveryConfigException(
                    ErrorKind.IDENTITY_WITHOUT_MTLS_CERT,
                    "discovery_identity",
                    "discovery_identity requires discovery_tls_cert and discovery_tls_key"
            );
        }

        Long staleAfterMs = rawStale != null ? parseStaleAfterMs(rawStale) : null;
        String tlsRoots = rawTlsRoots != null ? validateFilePath("tls_roots", rawTlsRoots) : null;
        String target = rawTarget != null ? validateTarget(rawTarget) : DEFAULT_TARGET;
        String zone = rawZone != null ? validateStrictZoneName(rawZone) : null;
        String zonePolicy = rawZonePolicy != null ? validateZonePolicy(rawZonePolicy) : DEFAULT_ZONE_POLICY;
        if ("strict".equals(zonePolicy) && zone == null) {
            throw new ManagedDiscoveryConfigException(
                    ErrorKind.STRICT_ZONE_POLICY_WITHOUT_ZONE,
                    "zone_policy",
                    "zone_policy=strict requires zone to be configured"
            );
        }

        return new DiscoveryConnectConfig(
                addrs,
                cluster,
                authority,
                discRoots,
                discCert,
                discKey,
                identity,
                staleAfterMs,
                tlsRoots,
                target,
                zone,
                zonePolicy
        );
    }

    public List<HostPort> addrs() {
        return discoveryAddrs;
    }

    public String authority() {
        return discoveryAuthority;
    }

    public String cluster() {
        return discoveryCluster;
    }

    public List<HostPort> discoveryAddrs() {
        return discoveryAddrs;
    }

    public String discoveryAuthority() {
        return discoveryAuthority;
    }

    public String discoveryCluster() {
        return discoveryCluster;
    }

    public String discoveryIdentity() {
        return discoveryIdentity;
    }

    public Long discoveryStaleAfterMs() {
        return discoveryStaleAfterMs;
    }

    public String discoveryTlsCert() {
        return discoveryTlsCert;
    }

    public String discoveryTlsKey() {
        return discoveryTlsKey;
    }

    public String discoveryTlsRoots() {
        return discoveryTlsRoots;
    }

    /**
     * Effective CA PEM path for connecting to coordinator discovery endpoints:
     * prefers {@code discovery_tls_roots}, falls back to {@code tls_roots}, or {@code null}
     * (standard JVM/OS trust roots).
     */
    public String effectiveDiscoveryTlsRoots() {
        return discoveryTlsRoots != null ? discoveryTlsRoots : tlsRoots;
    }

    /**
     * Effective CA PEM path for connecting to discovered QuestDB QWP servers:
     * prefers {@code tls_roots}, falls back to {@code discovery_tls_roots}, or {@code null}
     * (standard JVM/OS trust roots).
     */
    public String effectiveQwpTlsRoots() {
        return tlsRoots != null ? tlsRoots : discoveryTlsRoots;
    }

    public long effectiveStaleAfterMs() {
        return discoveryStaleAfterMs != null ? discoveryStaleAfterMs.longValue() : DEFAULT_STALE_AFTER_MS;
    }

    @Override
    public boolean equals(Object o) {
        if (this == o) {
            return true;
        }
        if (!(o instanceof DiscoveryConnectConfig)) {
            return false;
        }
        DiscoveryConnectConfig that = (DiscoveryConnectConfig) o;
        return discoveryAddrs.equals(that.discoveryAddrs)
                && Objects.equals(discoveryCluster, that.discoveryCluster)
                && Objects.equals(discoveryAuthority, that.discoveryAuthority)
                && Objects.equals(discoveryTlsRoots, that.discoveryTlsRoots)
                && Objects.equals(discoveryTlsCert, that.discoveryTlsCert)
                && Objects.equals(discoveryTlsKey, that.discoveryTlsKey)
                && Objects.equals(discoveryIdentity, that.discoveryIdentity)
                && Objects.equals(discoveryStaleAfterMs, that.discoveryStaleAfterMs)
                && Objects.equals(tlsRoots, that.tlsRoots)
                && target.equals(that.target)
                && Objects.equals(zone, that.zone)
                && zonePolicy.equals(that.zonePolicy);
    }

    @Override
    public int hashCode() {
        return Objects.hash(
                discoveryAddrs,
                discoveryCluster,
                discoveryAuthority,
                discoveryTlsRoots,
                discoveryTlsCert,
                discoveryTlsKey,
                discoveryIdentity,
                discoveryStaleAfterMs,
                tlsRoots,
                target,
                zone,
                zonePolicy
        );
    }

    public String identity() {
        return discoveryIdentity;
    }

    public Long staleAfterMs() {
        return discoveryStaleAfterMs;
    }

    public String target() {
        return target;
    }

    public String tlsCert() {
        return discoveryTlsCert;
    }

    public String tlsKey() {
        return discoveryTlsKey;
    }

    public String tlsRoots() {
        return tlsRoots;
    }

    /**
     * Leaves out options whose values can be a secret or key given in place of a path or name.
     */
    @Override
    public String toString() {
        return "DiscoveryConnectConfig{"
                + "discoveryAddrs=" + discoveryAddrs
                + ", discoveryAuthority='" + discoveryAuthority + '\''
                + ", discoveryStaleAfterMs=" + discoveryStaleAfterMs
                + ", usesMtls=" + usesMtls()
                + ", target='" + target + '\''
                + ", zone='" + zone + '\''
                + ", zonePolicy='" + zonePolicy + '\''
                + '}';
    }

    /**
     * Returns {@code true} iff optional client mTLS credentials were supplied for discovery.
     */
    public boolean usesMtls() {
        return discoveryTlsCert != null;
    }

    public String zone() {
        return zone;
    }

    public String zonePolicy() {
        return zonePolicy;
    }

    static boolean isAsciiDigit(char c) {
        return c >= '0' && c <= '9';
    }

    static boolean isAsciiLower(char c) {
        return c >= 'a' && c <= 'z';
    }

    static boolean isPrintableAsciiNoWs(String s) {
        for (int i = 0, n = s.length(); i < n; i++) {
            char c = s.charAt(i);
            if (c < 0x21 || c > 0x7E) {
                return false;
            }
        }
        return true;
    }

    static String validateStrictLowerUuid(String raw, ErrorKind kind, String message) {
        if (raw == null || raw.length() != 36) {
            throw new ManagedDiscoveryConfigException(kind, message);
        }
        for (int i = 0; i < 36; i++) {
            char c = raw.charAt(i);
            boolean dash = i == 8 || i == 13 || i == 18 || i == 23;
            if (dash) {
                if (c != '-') {
                    throw new ManagedDiscoveryConfigException(kind, message);
                }
            } else if (!((c >= '0' && c <= '9') || (c >= 'a' && c <= 'f'))) {
                throw new ManagedDiscoveryConfigException(kind, message);
            }
        }
        return raw;
    }

    private static String canonicalIpv6(byte[] bytes) {
        // RFC 5952 canonical compressed lowercase IPv6 representation (matches Rust Ipv6Addr::to_string).
        int[] groups = new int[8];
        for (int i = 0; i < 8; i++) {
            groups[i] = ((bytes[i * 2] & 0xFF) << 8) | (bytes[i * 2 + 1] & 0xFF);
        }
        if (groups[0] == 0 && groups[1] == 0 && groups[2] == 0 && groups[3] == 0
                && groups[4] == 0 && groups[5] == 0xFFFF) {
            return "::ffff:" + (bytes[12] & 0xFF) + "." + (bytes[13] & 0xFF)
                    + "." + (bytes[14] & 0xFF) + "." + (bytes[15] & 0xFF);
        }
        int bestStart = -1;
        int bestLen = 0;
        int curStart = -1;
        int curLen = 0;
        for (int i = 0; i < 8; i++) {
            if (groups[i] == 0) {
                if (curStart < 0) {
                    curStart = i;
                    curLen = 1;
                } else {
                    curLen++;
                }
                if (curLen > bestLen) {
                    bestStart = curStart;
                    bestLen = curLen;
                }
            } else {
                curStart = -1;
                curLen = 0;
            }
        }
        if (bestLen < 2) {
            bestStart = -1;
            bestLen = 0;
        }
        StringBuilder sb = new StringBuilder(39);
        for (int i = 0; i < 8; i++) {
            if (i == bestStart) {
                sb.append("::");
                i += bestLen - 1;
                continue;
            }
            if (i > 0 && !(bestStart >= 0 && i == bestStart + bestLen)) {
                sb.append(':');
            }
            sb.append(Integer.toHexString(groups[i]));
        }
        return sb.toString();
    }

    private static boolean hasLeadingOrTrailingWhitespace(String val) {
        if (val.isEmpty()) {
            return false;
        }
        int first = val.codePointAt(0);
        int last = val.codePointBefore(val.length());
        return isUnicodeWhitespace(first) || isUnicodeWhitespace(last);
    }

    private static boolean isUnicodeWhitespace(int cp) {
        return Character.isWhitespace(cp) || Character.isSpaceChar(cp) || cp <= 0x20;
    }

    private static int indexOfControlCharacter(CharSequence text) {
        for (int i = 0, n = text.length(); i < n; i++) {
            char c = text.charAt(i);
            if (c < 0x20 || (c >= 0x7F && c <= 0x9F)) {
                return i;
            }
        }
        return -1;
    }

    private static ManagedDiscoveryConfigException invalidStaleAfterMs() {
        return new ManagedDiscoveryConfigException(
                ErrorKind.INVALID_STALE_AFTER_MS,
                "discovery_stale_after_ms",
                "invalid discovery_stale_after_ms value (expected 1..=" + MAX_STALE_AFTER_MS
                        + ", only digits, no zero in front)"
        );
    }

    private static boolean isDiscoveryOwnedKey(String key) {
        return DISCOVERY_ALL_KEYS.contains(key);
    }

    private static boolean isValidDnsHostname(String host) {
        if (host.isEmpty() || host.length() > 253 || host.charAt(0) == '.' || host.charAt(host.length() - 1) == '.') {
            return false;
        }
        int start = 0;
        String lastLabel = "";
        int len = host.length();
        boolean hasPunycode = false;
        while (start <= len) {
            int dot = host.indexOf('.', start);
            int end = dot < 0 ? len : dot;
            int labelLen = end - start;
            if (labelLen == 0 || labelLen > 63) {
                return false;
            }
            char first = host.charAt(start);
            char last = host.charAt(end - 1);
            if (first == '-' || last == '-') {
                return false;
            }
            for (int i = start; i < end; i++) {
                char c = host.charAt(i);
                if (!isAsciiLower(c) && !isAsciiDigit(c) && c != '-') {
                    return false;
                }
            }
            if (labelLen >= 4
                    && host.charAt(start) == 'x'
                    && host.charAt(start + 1) == 'n'
                    && host.charAt(start + 2) == '-'
                    && host.charAt(start + 3) == '-') {
                hasPunycode = true;
            }
            lastLabel = host.substring(start, end);
            if (dot < 0) {
                break;
            }
            start = dot + 1;
        }
        boolean allDigits = true;
        for (int i = 0, n = lastLabel.length(); i < n; i++) {
            if (!isAsciiDigit(lastLabel.charAt(i))) {
                allDigits = false;
                break;
            }
        }
        if (allDigits) {
            return false;
        }
        // WHATWG ends_in_a_number: reject 0x/0X hex-only final label (e.g. 0x7f000001, 127.0.0.0x1, 0x).
        if (lastLabel.length() >= 2 && lastLabel.charAt(0) == '0' && lastLabel.charAt(1) == 'x') {
            boolean allHex = true;
            for (int i = 2, n = lastLabel.length(); i < n; i++) {
                char c = lastLabel.charAt(i);
                if (!isAsciiDigit(c) && !(c >= 'a' && c <= 'f')) {
                    allHex = false;
                    break;
                }
            }
            if (allHex) {
                return false;
            }
        }
        return !hasPunycode || Uts46Punycode.isValidPunycodeDomain(host);
    }

    private static boolean isValidKey(String key) {
        if (key.isEmpty() || !isAsciiLower(key.charAt(0))) {
            return false;
        }
        for (int i = 1, n = key.length(); i < n; i++) {
            char c = key.charAt(i);
            if (!isAsciiLower(c) && !isAsciiDigit(c) && c != '_') {
                return false;
            }
        }
        return true;
    }

    private static boolean isValidScheme(String scheme) {
        if (scheme.isEmpty() || !isAsciiLower(scheme.charAt(0))) {
            return false;
        }
        for (int i = 1, n = scheme.length(); i < n; i++) {
            char c = scheme.charAt(i);
            if (!isAsciiLower(c) && !isAsciiDigit(c)) {
                return false;
            }
        }
        return true;
    }

    private static Map<String, String> parseAttributes(String body, int bodyStart) {
        Map<String, String> attrs = new TreeMap<String, String>();
        int len = body.length();
        int i = 0;
        while (i < len) {
            int keyStart = i;
            while (i < len && body.charAt(i) != '=') {
                if (body.charAt(i) == ';') {
                    throw new ManagedDiscoveryConfigException(
                            ErrorKind.INVALID_SYNTAX,
                            "malformed attribute syntax: unexpected ';' before '=' in attribute key"
                    );
                }
                i++;
            }
            if (i >= len) {
                throw new ManagedDiscoveryConfigException(
                        ErrorKind.INVALID_SYNTAX,
                        "malformed attribute syntax: missing '=' in attribute segment"
                );
            }
            String key = body.substring(keyStart, i);
            if (!isValidKey(key)) {
                throw new ManagedDiscoveryConfigException(
                        ErrorKind.INVALID_SYNTAX,
                        "malformed attribute syntax: attribute key must match [a-z][a-z0-9_]*"
                );
            }
            if (key.length() > MAX_SHOWN_NAME_LENGTH) {
                throw new ManagedDiscoveryConfigException(
                        ErrorKind.UNKNOWN_KEY,
                        "unknown key at position " + (bodyStart + keyStart) + ": its name of " + key.length()
                                + " characters is not shown, it may be a secret"
                );
            }
            i++; // skip '='

            StringBuilder val = new StringBuilder();
            int chunkStart = i;
            while (i < len) {
                if (body.charAt(i) == ';') {
                    if (i + 1 < len && body.charAt(i + 1) == ';') {
                        val.append(body, chunkStart, i);
                        val.append(';');
                        i += 2;
                        chunkStart = i;
                    } else {
                        val.append(body, chunkStart, i);
                        i++;
                        chunkStart = i;
                        break;
                    }
                } else {
                    i++;
                }
            }
            if (chunkStart < i) {
                val.append(body, chunkStart, i);
            }

            String decoded = val.toString();
            if (decoded.isEmpty()) {
                throw new ManagedDiscoveryConfigException(
                        ErrorKind.EMPTY_VALUE,
                        key,
                        "empty value for key '" + key + "'"
                );
            }
            if (hasLeadingOrTrailingWhitespace(decoded)) {
                throw new ManagedDiscoveryConfigException(
                        ErrorKind.INVALID_SYNTAX,
                        key,
                        "malformed attribute syntax: leading or trailing whitespace in attribute value is forbidden"
                );
            }
            if (attrs.put(key, decoded) != null) {
                throw new ManagedDiscoveryConfigException(
                        ErrorKind.DUPLICATE_KEY,
                        key,
                        "duplicate key '" + key + "'"
                );
            }
        }
        return attrs;
    }

    private static int parseNonZeroPort(String raw) {
        if (raw.isEmpty() || (raw.length() > 1 && raw.charAt(0) == '0') || raw.length() > 5) {
            return -1;
        }
        int port = 0;
        for (int i = 0, n = raw.length(); i < n; i++) {
            char c = raw.charAt(i);
            if (!isAsciiDigit(c)) {
                return -1;
            }
            port = port * 10 + (c - '0');
        }
        if (port <= 0 || port > 65535) {
            return -1;
        }
        return port;
    }

    private static Long parseStaleAfterMs(String raw) {
        if (raw.isEmpty() || (raw.length() > 1 && raw.charAt(0) == '0') || raw.length() > 20) {
            throw invalidStaleAfterMs();
        }
        for (int i = 0, n = raw.length(); i < n; i++) {
            if (!isAsciiDigit(raw.charAt(i))) {
                throw invalidStaleAfterMs();
            }
        }
        long parsed;
        try {
            parsed = Long.parseLong(raw);
        } catch (NumberFormatException e) {
            throw invalidStaleAfterMs();
        }
        if (parsed <= 0L || parsed > MAX_STALE_AFTER_MS) {
            throw invalidStaleAfterMs();
        }
        return Long.valueOf(parsed);
    }

    private static String parseStrictIpv4(String host) {
        int dots = 0;
        int start = 0;
        int[] octets = new int[4];
        while (true) {
            int dot = host.indexOf('.', start);
            String seg = dot < 0 ? host.substring(start) : host.substring(start, dot);
            if (seg.isEmpty() || seg.length() > 3 || (seg.length() > 1 && seg.charAt(0) == '0')) {
                return null;
            }
            int val = 0;
            for (int i = 0, n = seg.length(); i < n; i++) {
                char c = seg.charAt(i);
                if (!isAsciiDigit(c)) {
                    return null;
                }
                val = val * 10 + (c - '0');
            }
            if (val > 255 || dots > 3) {
                return null;
            }
            octets[dots] = val;
            if (dot < 0) {
                break;
            }
            dots++;
            start = dot + 1;
        }
        if (dots != 3) {
            return null;
        }
        return octets[0] + "." + octets[1] + "." + octets[2] + "." + octets[3];
    }

    private static String parseStrictIpv6(String raw) {
        if (raw.isEmpty() || raw.indexOf('%') >= 0) {
            return null;
        }
        boolean hasColon = false;
        for (int i = 0, n = raw.length(); i < n; i++) {
            char c = raw.charAt(i);
            if (c == ':') {
                hasColon = true;
            } else if (!((c >= '0' && c <= '9') || (c >= 'a' && c <= 'f') || (c >= 'A' && c <= 'F') || c == '.')) {
                return null;
            }
        }
        if (!hasColon) {
            return null;
        }
        try {
            InetAddress addr = InetAddress.getByName("[" + raw + "]");
            if (!(addr instanceof Inet6Address)) {
                return null;
            }
            return canonicalIpv6(addr.getAddress());
        } catch (Exception e) {
            return null;
        }
    }

    private static List<HostPort> parseUniqueAddrList(String raw) {
        if (raw == null || raw.isEmpty()) {
            throw HostPort.invalidAddr(1);
        }
        try {
            io.questdb.client.impl.ConfigErrorText.checkSeparated(CONNECT_KEY, raw);
        } catch (IllegalArgumentException e) {
            throw new ManagedDiscoveryConfigException(
                    ErrorKind.SWALLOWED_SECRET_OPTION,
                    CONNECT_KEY,
                    e.getMessage()
            );
        }
        List<HostPort> out = new ArrayList<HostPort>();
        Set<HostPort> seen = new HashSet<HostPort>();
        int start = 0;
        while (true) {
            int comma = raw.indexOf(',', start);
            String part = comma < 0 ? raw.substring(start) : raw.substring(start, comma);
            if (part.isEmpty()) {
                throw HostPort.invalidAddr(out.size() + 1);
            }
            if (out.size() >= MAX_COORDINATOR_ADDRS) {
                throw new ManagedDiscoveryConfigException(
                        ErrorKind.TOO_MANY_ADDRS,
                        CONNECT_KEY,
                        "too many coordinator addresses (max " + MAX_COORDINATOR_ADDRS + ")"
                );
            }
            HostPort hp = HostPort.parse(part, out.size() + 1);
            if (!seen.add(hp)) {
                throw new ManagedDiscoveryConfigException(
                        ErrorKind.DUPLICATE_ADDR,
                        CONNECT_KEY,
                        "duplicate coordinator address '" + hp + "'"
                );
            }
            out.add(hp);
            if (comma < 0) {
                break;
            }
            start = comma + 1;
        }
        return out;
    }

    private static void rejectInlinePem(Map<String, String> attrs) {
        for (Map.Entry<String, String> e : attrs.entrySet()) {
            String v = e.getValue();
            if (v.contains("-----BEGIN") || v.contains("-----END")) {
                throw new ManagedDiscoveryConfigException(
                        ErrorKind.INLINE_SECRET_FORBIDDEN,
                        e.getKey(),
                        "inline secret or PEM material is forbidden in key '" + e.getKey()
                                + "'; discovery_tls_roots, discovery_tls_cert, discovery_tls_key, and tls_roots take file paths"
                );
            }
        }
    }

    private static String takeRequired(Map<String, String> attrs, String key) {
        String v = attrs.remove(key);
        if (v == null) {
            throw new ManagedDiscoveryConfigException(
                    ErrorKind.MISSING_REQUIRED_KEY,
                    key,
                    "missing required key '" + key + "'"
            );
        }
        return v;
    }

    private static String validateCluster(String raw) {
        try {
            io.questdb.client.impl.ConfigErrorText.checkSeparated("discovery_cluster", raw);
        } catch (IllegalArgumentException e) {
            throw new ManagedDiscoveryConfigException(
                    ErrorKind.SWALLOWED_SECRET_OPTION,
                    "discovery_cluster",
                    e.getMessage()
            );
        }
        if (raw.isEmpty() || raw.length() > MAX_CLUSTER_BYTES || !isPrintableAsciiNoWs(raw)) {
            throw new ManagedDiscoveryConfigException(
                    ErrorKind.INVALID_CLUSTER,
                    "discovery_cluster",
                    "invalid discovery_cluster name"
            );
        }
        return raw;
    }

    private static String validateFilePath(String key, String raw) {
        byte[] bytes = raw.getBytes(StandardCharsets.UTF_8);
        if (bytes.length == 0 || bytes.length > MAX_FILE_PATH_BYTES) {
            throw new ManagedDiscoveryConfigException(
                    ErrorKind.INVALID_PATH,
                    key,
                    "invalid path for key '" + key + "': path length must be 1..=" + MAX_FILE_PATH_BYTES + " bytes"
            );
        }
        for (int i = 0; i < bytes.length; i++) {
            int b = bytes[i] & 0xFF;
            if (b < 0x20 || b == 0x7F) {
                throw new ManagedDiscoveryConfigException(
                        ErrorKind.INVALID_PATH,
                        key,
                        "invalid path for key '" + key + "': control byte forbidden in path"
                );
            }
        }
        try {
            io.questdb.client.impl.ConfigErrorText.checkSeparated(key, raw);
        } catch (IllegalArgumentException e) {
            throw new ManagedDiscoveryConfigException(
                    ErrorKind.INVALID_PATH,
                    key,
                    e.getMessage()
            );
        }
        return raw;
    }

    private static String validateIdentity(String raw) {
        try {
            io.questdb.client.impl.ConfigErrorText.checkSeparated("discovery_identity", raw);
        } catch (IllegalArgumentException e) {
            throw new ManagedDiscoveryConfigException(
                    ErrorKind.SWALLOWED_SECRET_OPTION,
                    "discovery_identity",
                    e.getMessage()
            );
        }
        if (raw.isEmpty() || raw.length() > MAX_IDENTITY_BYTES || !isPrintableAsciiNoWs(raw)) {
            throw new ManagedDiscoveryConfigException(
                    ErrorKind.INVALID_IDENTITY,
                    "discovery_identity",
                    "invalid identity for key 'discovery_identity'"
            );
        }
        return raw;
    }

    private static String validateStrictZoneName(String raw) {
        if (raw.isEmpty() || raw.length() > MAX_ZONE_BYTES) {
            throw new ManagedDiscoveryConfigException(
                    ErrorKind.INVALID_ZONE,
                    "zone",
                    "invalid zone name"
            );
        }
        char first = raw.charAt(0);
        if (!isAsciiLower(first) && !isAsciiDigit(first)) {
            throw new ManagedDiscoveryConfigException(
                    ErrorKind.INVALID_ZONE,
                    "zone",
                    "invalid zone name"
            );
        }
        for (int i = 1, n = raw.length(); i < n; i++) {
            char c = raw.charAt(i);
            if (!isAsciiLower(c) && !isAsciiDigit(c) && c != '.' && c != '_' && c != '-') {
                throw new ManagedDiscoveryConfigException(
                        ErrorKind.INVALID_ZONE,
                        "zone",
                        "invalid zone name"
                );
            }
        }
        return raw;
    }

    private static String validateTarget(String raw) {
        if ("any".equals(raw) || "primary".equals(raw) || "replica".equals(raw)) {
            return raw;
        }
        throw new ManagedDiscoveryConfigException(
                ErrorKind.INVALID_TARGET,
                "target",
                "invalid target (expected 'any', 'primary', or 'replica')"
        );
    }

    private static String validateZonePolicy(String raw) {
        if ("prefer".equals(raw) || "strict".equals(raw)) {
            return raw;
        }
        throw new ManagedDiscoveryConfigException(
                ErrorKind.INVALID_ZONE_POLICY,
                "zone_policy",
                "invalid zone_policy (expected 'prefer' or 'strict')"
        );
    }

    /**
     * Validated {@code host:port} or {@code [ipv6]:port} coordinator endpoint with nonzero port.
     */
    public static final class HostPort {
        private final String host;
        private final int port;

        private HostPort(String host, int port) {
            this.host = host;
            this.port = port;
        }

        public static HostPort parse(String raw) {
            return parse(raw, 1);
        }

        private static ManagedDiscoveryConfigException invalidAddr(int entry) {
            return new ManagedDiscoveryConfigException(
                    ErrorKind.INVALID_ADDR,
                    CONNECT_KEY,
                    "invalid coordinator address: entry " + entry + " of discovery is not host:port or [ipv6]:port;"
                            + " a host is an IPv4 address or a name of up to 253 characters, a name has no dot at either end,"
                            + " each part between dots has 1 to 63 characters a-z, A-Z, 0-9 or '-' and no '-' at either end,"
                            + " and the last part is not a number; an IPv6 address has no zone and is not IPv4-mapped;"
                            + " a port is a number from 1 to 65535, only digits; numbers have no extra zero in front"
            );
        }

        private static HostPort parse(String raw, int entry) {
            if (raw == null || raw.isEmpty()) {
                throw invalidAddr(entry);
            }
            for (int i = 0, n = raw.length(); i < n; i++) {
                char c = raw.charAt(i);
                if (c == '/' || c == '?' || c == '#' || c == '@' || c == '\\' || c <= 0x20 || c >= 0x7F) {
                    throw invalidAddr(entry);
                }
            }
            if (raw.charAt(0) == '[') {
                int close = raw.indexOf(']');
                if (close < 0 || close + 2 >= raw.length() || raw.charAt(close + 1) != ':') {
                    throw invalidAddr(entry);
                }
                String ipv6 = parseStrictIpv6(raw.substring(1, close));
                if (ipv6 == null) {
                    throw invalidAddr(entry);
                }
                int port = parseNonZeroPort(raw.substring(close + 2));
                if (port < 0) {
                    throw invalidAddr(entry);
                }
                return new HostPort(ipv6, port);
            }

            int colon = raw.lastIndexOf(':');
            if (colon <= 0 || colon == raw.length() - 1) {
                throw invalidAddr(entry);
            }
            String hostPart = raw.substring(0, colon);
            String portPart = raw.substring(colon + 1);
            if (hostPart.indexOf(':') >= 0 || hostPart.indexOf('[') >= 0 || hostPart.indexOf(']') >= 0) {
                throw invalidAddr(entry);
            }
            int port = parseNonZeroPort(portPart);
            if (port < 0) {
                throw invalidAddr(entry);
            }

            String ipv4 = parseStrictIpv4(hostPart);
            if (ipv4 != null) {
                return new HostPort(ipv4, port);
            }
            String lower = hostPart.toLowerCase(Locale.ROOT);
            if (!isValidDnsHostname(lower)) {
                throw invalidAddr(entry);
            }
            return new HostPort(lower, port);
        }

        public String canonicalOrigin() {
            return "wss://" + hostHeader() + "/v1/discovery";
        }

        @Override
        public boolean equals(Object o) {
            if (this == o) {
                return true;
            }
            if (!(o instanceof HostPort)) {
                return false;
            }
            HostPort other = (HostPort) o;
            return port == other.port && host.equals(other.host);
        }

        @Override
        public int hashCode() {
            return Objects.hash(host, Integer.valueOf(port));
        }

        public String host() {
            return host;
        }

        public String hostHeader() {
            return host.indexOf(':') >= 0 ? "[" + host + "]:" + port : host + ":" + port;
        }

        public int port() {
            return port;
        }

        @Override
        public String toString() {
            return hostHeader();
        }
    }
}
