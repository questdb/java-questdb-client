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

import io.questdb.client.cutlass.qwp.client.managed.ManagedDiscoveryConfigException.ErrorKind;

import javax.net.ssl.KeyManagerFactory;
import javax.net.ssl.SSLContext;
import javax.net.ssl.TrustManagerFactory;
import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.AccessDeniedException;
import java.nio.file.FileSystemException;
import java.nio.file.Files;
import java.nio.file.InvalidPathException;
import java.nio.file.NoSuchFileException;
import java.nio.file.Paths;
import java.security.GeneralSecurityException;
import java.security.InvalidKeyException;
import java.security.KeyFactory;
import java.security.KeyStore;
import java.security.PrivateKey;
import java.security.SecureRandom;
import java.security.Signature;
import java.security.SignatureException;
import java.security.cert.Certificate;
import java.security.cert.CertificateFactory;
import java.security.cert.X509Certificate;
import java.security.spec.PKCS8EncodedKeySpec;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Base64;
import java.util.Collection;
import java.util.Collections;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.TreeSet;

/**
 * Pure-JDK X.509 PEM certificate/key loader, strict Subject Alternative Name (SAN)
 * identity resolver, and TLS 1.3 mTLS {@link SSLContext} builder.
 * <p>
 * Rules ({@code docs/tasks/R2-CLIENT.md} §2):
 * <ul>
 *   <li>Extracts DNS ({@code type 2}) and URI ({@code type 6}) SANs from the leaf
 *       {@link X509Certificate}, spelled as in the certificate: the coordinator compares
 *       {@code X-QuestDB-Identity} with them byte for byte.</li>
 *   <li>When {@code identity} is omitted, auto-selects the sole valid DNS/URI SAN if and only
 *       if the leaf certificate contains <strong>exactly one</strong>; fails closed on 0 or &gt;1 SANs.</li>
 *   <li>When {@code identity} is explicit, verifies it matches one of the leaf certificate's
 *       SANs before any socket is opened. A DNS name may differ in letter case; the identity
 *       is then the certificate's spelling.</li>
 * </ul>
 * A PEM file may hold a private key, also one that should hold only certificates, and so may an option that
 * takes a path or a name. The errors of the JDK and of security providers can quote both. The exceptions here
 * say what is wrong and do not quote or attach such errors. One case differs: once a file was read through a path,
 * the path is shown, and a later error of reading it is quoted and attached.
 */
public final class LeafCertificateIdentity {

    private static final int GENERAL_NAME_DNS = 2;
    private static final int GENERAL_NAME_URI = 6;
    private static final int MAX_SAN_LENGTH = 1_028;

    // DER-encoded OID for rsaEncryption (1.2.840.113549.1.1.1) with NULL parameters:
    // SEQUENCE { OID 1.2.840.113549.1.1.1, NULL }
    private static final byte[] PKCS8_RSA_ALGID = new byte[]{
            0x30, 0x0D,
            0x06, 0x09, 0x2A, (byte) 0x86, 0x48, (byte) 0x86, (byte) 0xF7, 0x0D, 0x01, 0x01, 0x01,
            0x05, 0x00
    };

    private static final byte[] OID_RSA = new byte[]{
            0x2A, (byte) 0x86, 0x48, (byte) 0x86, (byte) 0xF7, 0x0D, 0x01, 0x01, 0x01
    };
    private static final byte[] OID_EC = new byte[]{
            0x2A, (byte) 0x86, 0x48, (byte) 0xCE, 0x3D, 0x02, 0x01
    };
    private static final byte[] OID_ED25519 = new byte[]{0x2B, 0x65, 0x70};
    private static final byte[] OID_ED448 = new byte[]{0x2B, 0x65, 0x71};

    private final Set<String> dnsSans;
    private final Set<String> uriSans;

    private LeafCertificateIdentity(Set<String> dnsSans, Set<String> uriSans) {
        this.dnsSans = Collections.unmodifiableSet(dnsSans);
        this.uriSans = Collections.unmodifiableSet(uriSans);
    }

    /**
     * Build a TLS 1.3 mutual-TLS {@link SSLContext} anchored exclusively on {@code tlsRootsPath}
     * (never falling back to ambient OS trust roots) and authenticating with {@code tlsCertPath}
     * + {@code tlsKeyPath}.
     */
    public static SSLContext buildMtlsSslContext(
            String tlsRootsPath,
            String tlsCertPath,
            String tlsKeyPath
    ) {
        List<X509Certificate> roots = loadCertificateChain(tlsRootsPath, "discovery_tls_roots");
        List<X509Certificate> clientChain = loadCertificateChain(tlsCertPath, "discovery_tls_cert");
        PrivateKey clientKey = loadPrivateKey(tlsKeyPath);
        return buildMtlsSslContext(roots, clientChain, clientKey);
    }

    /**
     * Build a server-authenticated one-way TLS 1.3 {@link SSLContext} (no client certificate).
     * When {@code roots} is non-null, trusts exclusively those CA certificates (never falling back
     * to ambient OS trust roots); when {@code roots} is {@code null}, uses the JVM's default trust
     * roots (for public or enterprise CAs).
     */
    public static SSLContext buildOneWayTlsSslContext(List<X509Certificate> roots) {
        return buildTlsSslContext(roots, null, null);
    }

    /**
     * Build a TLS 1.3 {@link SSLContext} supporting both one-way TLS (when {@code clientChain}
     * and {@code clientKey} are both {@code null}) and mutual TLS (when both are supplied).
     * When {@code roots} is {@code null}, uses the JVM's default trust roots; when {@code roots}
     * is non-null, anchors trust exclusively on {@code roots} (rejecting an empty list).
     */
    public static SSLContext buildTlsSslContext(
            List<X509Certificate> roots,
            List<X509Certificate> clientChain,
            PrivateKey clientKey
    ) {
        if (roots != null && roots.isEmpty()) {
            throw new ManagedDiscoveryConfigException(
                    ErrorKind.CERT_LOAD_FAILED,
                    "discovery_tls_roots",
                    "no CA certificates found in discovery_tls_roots"
            );
        }
        boolean mtls = clientChain != null || clientKey != null;
        if (mtls) {
            if (clientChain == null || clientChain.isEmpty()) {
                throw new ManagedDiscoveryConfigException(
                        ErrorKind.CERT_LOAD_FAILED,
                        "discovery_tls_cert",
                        "no leaf certificate found in discovery_tls_cert"
                );
            }
            if (clientKey == null) {
                throw new ManagedDiscoveryConfigException(
                        ErrorKind.KEY_LOAD_FAILED,
                        "discovery_tls_key",
                        "missing private key"
                );
            }
            checkKeyMatchesCertificate(clientChain.get(0), clientKey);
            checkNamesAreReadable(clientChain);
        }
        String trustStoreType = KeyStore.getDefaultType();
        String step = "trusted certificates in a key store of type " + trustStoreType;
        try {
            KeyStore trustStore = null;
            if (roots != null) {
                trustStore = KeyStore.getInstance(trustStoreType);
                trustStore.load(null, null);
                for (int i = 0; i < roots.size(); i++) {
                    trustStore.setCertificateEntry("root-" + i, roots.get(i));
                }
            }
            String trustAlgorithm = TrustManagerFactory.getDefaultAlgorithm();
            step = "trust manager factory " + trustAlgorithm + " (ssl.TrustManagerFactory.algorithm)";
            TrustManagerFactory tmf = TrustManagerFactory.getInstance(trustAlgorithm);
            tmf.init(trustStore);

            javax.net.ssl.KeyManager[] keyManagers = null;
            if (mtls) {
                step = "client certificate and key in a key store of type PKCS12";
                char[] ephemeralPass = new char[0];
                KeyStore keyStore;
                try {
                    keyStore = createKeyStore("PKCS12", ephemeralPass, clientChain, clientKey);
                } catch (Exception e) {
                    // A JVM limited to the algorithms that FIPS approves has no PKCS12, or one that cannot protect a key.
                    String keyStoreType = KeyStore.getDefaultType();
                    if (e instanceof ManagedDiscoveryConfigException || "PKCS12".equalsIgnoreCase(keyStoreType)) {
                        throw e;
                    }
                    step += " or " + keyStoreType;
                    keyStore = createKeyStore(keyStoreType, ephemeralPass, clientChain, clientKey);
                }
                String keyAlgorithm = KeyManagerFactory.getDefaultAlgorithm();
                step = "key manager factory " + keyAlgorithm + " (ssl.KeyManagerFactory.algorithm)";
                KeyManagerFactory kmf = KeyManagerFactory.getInstance(keyAlgorithm);
                kmf.init(keyStore, ephemeralPass);
                keyManagers = kmf.getKeyManagers();
            }

            step = "TLSv1.3 context";
            SSLContext ctx = SSLContext.getInstance("TLSv1.3");
            ctx.init(keyManagers, tmf.getTrustManagers(), new SecureRandom());
            return ctx;
        } catch (ManagedDiscoveryConfigException e) {
            throw e;
        } catch (Exception e) {
            throw new ManagedDiscoveryConfigException(
                    ErrorKind.CERT_LOAD_FAILED,
                    "this JVM cannot set up the " + step + ": " + e.getClass().getName()
                            + "; check its security providers and java.security settings"
            );
        }
    }

    /**
     * Build a TLS 1.3 mutual-TLS {@link SSLContext} from already-loaded certificates and private key.
     */
    public static SSLContext buildMtlsSslContext(
            List<X509Certificate> roots,
            List<X509Certificate> clientChain,
            PrivateKey clientKey
    ) {
        if (roots == null || roots.isEmpty()) {
            throw new ManagedDiscoveryConfigException(
                    ErrorKind.CERT_LOAD_FAILED,
                    "discovery_tls_roots",
                    "no CA certificates found in discovery_tls_roots"
            );
        }
        if (clientChain == null || clientChain.isEmpty()) {
            throw new ManagedDiscoveryConfigException(
                    ErrorKind.CERT_LOAD_FAILED,
                    "discovery_tls_cert",
                    "no leaf certificate found in discovery_tls_cert"
            );
        }
        if (clientKey == null) {
            throw new ManagedDiscoveryConfigException(
                    ErrorKind.KEY_LOAD_FAILED,
                    "discovery_tls_key",
                    "missing private key"
            );
        }
        return buildTlsSslContext(roots, clientChain, clientKey);
    }

    /**
     * Extract validated DNS (type 2) and URI (type 6) SANs from {@code leaf}, spelled as in the certificate.
     */
    public static LeafCertificateIdentity extractFromCertificate(X509Certificate leaf) {
        if (leaf == null) {
            throw new ManagedDiscoveryConfigException(
                    ErrorKind.CERT_LOAD_FAILED,
                    "discovery_tls_cert",
                    "leaf certificate is null"
            );
        }
        Set<String> dns = new TreeSet<>();
        Set<String> uri = new TreeSet<>();
        Collection<List<?>> altNames;
        try {
            altNames = leaf.getSubjectAlternativeNames();
        } catch (GeneralSecurityException e) {
            throw new ManagedDiscoveryConfigException(
                    ErrorKind.CERT_LOAD_FAILED,
                    "discovery_tls_cert",
                    "failed to parse certificate Subject Alternative Names"
            );
        }
        if (altNames != null) {
            for (List<?> entry : altNames) {
                if (entry == null || entry.size() < 2) {
                    continue;
                }
                Object typeObj = entry.get(0);
                Object valObj = entry.get(1);
                if (!(typeObj instanceof Integer) || !(valObj instanceof String)) {
                    continue;
                }
                int type = ((Integer) typeObj).intValue();
                String rawVal = (String) valObj;
                if (type == GENERAL_NAME_DNS) {
                    if (isValidSanAscii(rawVal)) {
                        dns.add(rawVal);
                    }
                } else if (type == GENERAL_NAME_URI) {
                    if (isValidSanAscii(rawVal)) {
                        uri.add(rawVal);
                    }
                }
            }
        }
        return new LeafCertificateIdentity(dns, uri);
    }

    /**
     * Load all X.509 certificates from a PEM file at {@code path}.
     */
    public static List<X509Certificate> loadCertificateChain(String path, String keyName) {
        byte[] bytes = readFileBytes(path, keyName, ErrorKind.CERT_LOAD_FAILED, false);
        return parsePemCertificates(bytes, path, keyName);
    }

    /**
     * Load a private key from a PEM file (PKCS#8 {@code PRIVATE KEY}, PKCS#1 {@code RSA PRIVATE KEY},
     * or SEC1 {@code EC PRIVATE KEY}).
     */
    public static PrivateKey loadPrivateKey(String path) {
        byte[] bytes = readFileBytes(path, "discovery_tls_key", ErrorKind.KEY_LOAD_FAILED, false);
        return parsePemPrivateKey(bytes, path);
    }

    /**
     * Parse X.509 certificates from PEM bytes.
     */
    public static List<X509Certificate> parsePemCertificates(byte[] pemBytes, String sourceDesc, String keyName) {
        if (pemBytes == null || pemBytes.length == 0) {
            throw new ManagedDiscoveryConfigException(
                    ErrorKind.CERT_LOAD_FAILED,
                    keyName,
                    "empty PEM certificate file [" + sourceDesc + "]"
            );
        }
        if (isLastPemBlockTruncated(pemBytes)) {
            // Newer JDKs drop an unfinished last block without an error.
            throw new ManagedDiscoveryConfigException(
                    ErrorKind.CERT_LOAD_FAILED,
                    keyName,
                    "failed to parse X.509 certificate PEM [" + sourceDesc + "]: its last PEM block has no complete END line"
            );
        }
        Collection<? extends Certificate> certs;
        try {
            certs = CertificateFactory.getInstance("X.509").generateCertificates(new ByteArrayInputStream(pemBytes));
        } catch (Exception ignored) {
            // Its message can quote a private key in the file.
            certs = null;
        }
        if (certs == null || certs.isEmpty()) {
            throw new ManagedDiscoveryConfigException(
                    ErrorKind.CERT_LOAD_FAILED,
                    keyName,
                    "failed to parse X.509 certificate PEM [" + sourceDesc + "]: " + describeCertificateDefect(pemBytes)
            );
        }
        List<X509Certificate> out = new ArrayList<>(certs.size());
        for (Certificate c : certs) {
            if (!(c instanceof X509Certificate)) {
                throw new ManagedDiscoveryConfigException(
                        ErrorKind.CERT_LOAD_FAILED,
                        keyName,
                        "non-X.509 certificate in PEM [" + sourceDesc + "]"
                );
            }
            out.add((X509Certificate) c);
        }
        return out;
    }

    /**
     * Parse a private key from PEM bytes (supports PKCS#8, PKCS#1 RSA, and SEC1 EC).
     */
    public static PrivateKey parsePemPrivateKey(byte[] pemBytes, String sourceDesc) {
        if (pemBytes == null || pemBytes.length == 0) {
            throw new ManagedDiscoveryConfigException(
                    ErrorKind.KEY_LOAD_FAILED,
                    "discovery_tls_key",
                    "empty PEM private key [" + sourceDesc + "]"
            );
        }
        String pem = new String(pemBytes, StandardCharsets.US_ASCII);
        PemBlock block = extractFirstPrivateKeyBlock(pem, sourceDesc);
        if (block == null) {
            throw new ManagedDiscoveryConfigException(
                    ErrorKind.KEY_LOAD_FAILED,
                    "discovery_tls_key",
                    "no supported PEM private key block found in [" + sourceDesc + "]"
            );
        }
        byte[] pkcs8Der;
        String preferredAlg = null;
        if ("PRIVATE KEY".equals(block.label)) {
            pkcs8Der = block.der;
            preferredAlg = detectPkcs8KeyAlgorithm(pkcs8Der);
        } else if ("RSA PRIVATE KEY".equals(block.label)) {
            pkcs8Der = wrapPkcs1RsaInPkcs8(block.der);
            preferredAlg = "RSA";
        } else if ("EC PRIVATE KEY".equals(block.label)) {
            pkcs8Der = wrapSec1EcInPkcs8(block.der, sourceDesc);
            preferredAlg = "EC";
        } else {
            throw new ManagedDiscoveryConfigException(
                    ErrorKind.KEY_LOAD_FAILED,
                    "discovery_tls_key",
                    "unsupported PEM private key type '" + block.label + "' in [" + sourceDesc + "]"
            );
        }

        List<String> candidates = new ArrayList<>();
        if (preferredAlg != null) {
            candidates.add(preferredAlg);
        }
        for (String fallback : new String[]{"EC", "RSA", "Ed25519", "Ed448"}) {
            if (!candidates.contains(fallback)) {
                candidates.add(fallback);
            }
        }
        PKCS8EncodedKeySpec spec = new PKCS8EncodedKeySpec(pkcs8Der);
        for (int i = 0; i < candidates.size(); i++) {
            try {
                return KeyFactory.getInstance(candidates.get(i)).generatePrivate(spec);
            } catch (Exception ignored) {
                // Try the next algorithm.
            }
        }
        throw new ManagedDiscoveryConfigException(
                ErrorKind.KEY_LOAD_FAILED,
                "discovery_tls_key",
                "failed to decode private key [" + sourceDesc + "]: it is damaged, in another format than its BEGIN line names,"
                        + " or of a kind that this client or this JVM does not support"
        );
    }

    /**
     * Load the leaf certificate from {@code tlsCertPath} and resolve/verify {@code X-QuestDB-Identity}.
     */
    public static String resolveFromPemFile(String tlsCertPath, String explicitIdentity) {
        List<X509Certificate> chain = loadCertificateChain(tlsCertPath, "discovery_tls_cert");
        LeafCertificateIdentity leafId = extractFromCertificate(chain.get(0));
        return leafId.resolveIdentity(explicitIdentity);
    }

    public Set<String> dnsSans() {
        return dnsSans;
    }

    /**
     * Resolves {@code X-QuestDB-Identity} from this leaf certificate's SANs.
     *
     * @param explicitIdentity explicit {@code discovery_identity=...} selector from the connect string, or {@code null} when omitted
     * @return the {@code X-QuestDB-Identity} value to present on {@code WSS /v1/discovery}, spelled as in the certificate
     * @throws ManagedDiscoveryConfigException if the identity cannot be unambiguously resolved or is absent from the cert SANs
     */
    public String resolveIdentity(String explicitIdentity) {
        if (explicitIdentity != null) {
            if (uriSans.contains(explicitIdentity) || dnsSans.contains(explicitIdentity)) {
                return explicitIdentity;
            }
            String match = null;
            for (String san : dnsSans) {
                if (san.equalsIgnoreCase(explicitIdentity)) {
                    if (match != null) {
                        throw new ManagedDiscoveryConfigException(
                                ErrorKind.AMBIGUOUS_SAN,
                                "discovery_identity",
                                "explicit discovery_identity '" + explicitIdentity + "' matches several DNS SANs that differ only in letter case;"
                                        + " spell it as in the leaf certificate"
                        );
                    }
                    match = san;
                }
            }
            if (match != null) {
                return match;
            }
            throw new ManagedDiscoveryConfigException(
                    ErrorKind.IDENTITY_NOT_IN_CERT_SANS,
                    "discovery_identity",
                    "the value of discovery_identity does not match any valid DNS or URI SAN of the first certificate in discovery_tls_cert"
            );
        }

        int total = dnsSans.size() + uriSans.size();
        if (total == 0) {
            throw new ManagedDiscoveryConfigException(
                    ErrorKind.NO_VALID_SAN,
                    "discovery_identity",
                    "the first certificate in discovery_tls_cert contains 0 valid DNS/URI SANs; it must be the client certificate, with a DNS or URI SAN"
            );
        }
        if (total > 1) {
            throw new ManagedDiscoveryConfigException(
                    ErrorKind.AMBIGUOUS_SAN,
                    "discovery_identity",
                    "the first certificate in discovery_tls_cert contains " + total + " valid DNS/URI SANs; explicit discovery_identity=<san>; is required"
            );
        }
        if (!uriSans.isEmpty()) {
            return uriSans.iterator().next();
        }
        return dnsSans.iterator().next();
    }

    public Set<String> uriSans() {
        return uriSans;
    }

    /**
     * @param isKnownPath whether a file was read through {@code path} before; until then it may be a key given in
     *                    place of a path, so the exception neither shows it nor attaches the I/O error
     */
    static byte[] readFileBytes(String path, String keyName, ErrorKind errorKind, boolean isKnownPath) {
        try {
            return Files.readAllBytes(Paths.get(path));
        } catch (IOException | RuntimeException e) {
            if (!isKnownPath) {
                throw new ManagedDiscoveryConfigException(
                        errorKind,
                        keyName,
                        "failed to read the file that " + keyName + " names: " + describeReadFailure(e, path)
                                + "; " + keyName + " takes a file path (its value is not shown, it may be a key)"
                );
            }
            throw new ManagedDiscoveryConfigException(
                    errorKind,
                    keyName,
                    "failed to read " + keyName + " from '" + path + "': " + e.getMessage(),
                    e
            );
        }
    }

    /**
     * A key store refuses certificates that do not form a chain, with the same exception as for a problem of the JVM.
     */
    private static void checkCertificatesFormChain(List<X509Certificate> certs) {
        boolean isChain = new HashSet<>(certs).size() == certs.size();
        for (int i = 1, n = certs.size(); i < n; i++) {
            isChain &= certs.get(i - 1).getIssuerX500Principal().equals(certs.get(i).getSubjectX500Principal());
        }
        if (!isChain) {
            throw new ManagedDiscoveryConfigException(
                    ErrorKind.CERT_LOAD_FAILED,
                    "discovery_tls_cert",
                    "the certificates in discovery_tls_cert do not form a chain; discovery_tls_cert takes the client certificate first,"
                            + " then the certificate of its issuer, and so on, each one once"
            );
        }
    }

    /**
     * The JDK accepts any pair and only the TLS peer notices a mismatch, so sign and verify a probe here.
     */
    private static void checkKeyMatchesCertificate(X509Certificate leaf, PrivateKey key) {
        boolean isMatch = false;
        try {
            String keyAlgorithm = key.getAlgorithm();
            Signature signature = Signature.getInstance(
                    "EC".equals(keyAlgorithm) ? "SHA256withECDSA"
                            : "RSA".equals(keyAlgorithm) ? "SHA256withRSA"
                            : keyAlgorithm
            );
            byte[] probe = new byte[]{1};
            signature.initSign(key);
            signature.update(probe);
            byte[] signed = signature.sign();
            try {
                signature.initVerify(leaf.getPublicKey());
                signature.update(probe);
                isMatch = signature.verify(signed);
            } catch (InvalidKeyException | SignatureException ignored) {
                // The certificate holds a key of another algorithm or size.
            }
        } catch (Exception e) {
            throw new ManagedDiscoveryConfigException(
                    ErrorKind.KEY_LOAD_FAILED,
                    "discovery_tls_key",
                    "cannot check that the private key in discovery_tls_key matches the certificate in discovery_tls_cert: " + e.getClass().getName()
            );
        }
        if (!isMatch) {
            throw new ManagedDiscoveryConfigException(
                    ErrorKind.KEY_LOAD_FAILED,
                    "discovery_tls_key",
                    "the private key in discovery_tls_key does not match the first certificate in discovery_tls_cert"
            );
        }
    }

    /**
     * The JDK refuses a certificate with a malformed name when it reads the file. Other providers load it, and the TLS
     * handshake then fails when it needs the name.
     */
    private static void checkNamesAreReadable(List<X509Certificate> certs) {
        try {
            for (int i = 0, n = certs.size(); i < n; i++) {
                certs.get(i).getIssuerX500Principal();
                certs.get(i).getSubjectX500Principal();
            }
        } catch (RuntimeException e) {
            throw new ManagedDiscoveryConfigException(
                    ErrorKind.CERT_LOAD_FAILED,
                    "discovery_tls_cert",
                    "this JVM cannot read the issuer or subject name of a certificate in discovery_tls_cert"
            );
        }
    }

    private static KeyStore createKeyStore(
            String type,
            char[] password,
            List<X509Certificate> clientChain,
            PrivateKey clientKey
    ) throws GeneralSecurityException, IOException {
        KeyStore keyStore = KeyStore.getInstance(type);
        keyStore.load(null, null);
        try {
            keyStore.setKeyEntry("client", clientKey, password, clientChain.toArray(new Certificate[0]));
        } catch (GeneralSecurityException | RuntimeException e) {
            // Only now: some key stores sort the certificates themselves.
            checkCertificatesFormChain(clientChain);
            throw e;
        }
        return keyStore;
    }

    private static String describeCertificateDefect(byte[] pemBytes) {
        String pem = new String(pemBytes, StandardCharsets.US_ASCII);
        if (pem.contains("PRIVATE KEY-----")) {
            return "it holds a private key; keep only certificates in this file";
        }
        if (!pem.contains("CERTIFICATE-----")) {
            return "it holds no PEM certificate block";
        }
        return "this JVM cannot read the certificates in it: the file is damaged or in a form the JVM does not support;"
                + " keytool -printcert -v -file <file> shows the reason";
    }

    /**
     * Names the kind of error without the path, which the messages of these exceptions hold.
     */
    private static String describeReadFailure(Exception e, String path) {
        if (e instanceof InvalidPathException) {
            return "this JVM cannot use it as a path; one with characters outside ASCII needs a UTF-8 locale";
        }
        if (!(e instanceof IOException)) {
            return e.getClass().getName();
        }
        // Each system reports a directory with another error, Windows as a missing permission.
        if (Files.isDirectory(Paths.get(path))) {
            return "it is a directory";
        }
        if (e instanceof NoSuchFileException) {
            return "no such file";
        }
        if (e instanceof AccessDeniedException) {
            return "no permission";
        }
        if (e instanceof FileSystemException) {
            return ((FileSystemException) e).getReason();
        }
        return "reading its content failed with " + e.getClass().getName();
    }

    private static String detectPkcs8KeyAlgorithm(byte[] pkcs8Der) {
        // PrivateKeyInfo ::= SEQUENCE { version INTEGER, privateKeyAlgorithm AlgorithmIdentifier, ... }
        try {
            DerSlice top = readDerTlv(pkcs8Der, 0, pkcs8Der.length, 0x30);
            DerSlice ver = readDerAny(pkcs8Der, top.valueStart, top.end);
            DerSlice algSeq = readDerTlv(pkcs8Der, ver.end, top.end, 0x30);
            DerSlice oid = readDerTlv(pkcs8Der, algSeq.valueStart, algSeq.end, 0x06);
            byte[] oidBytes = Arrays.copyOfRange(pkcs8Der, oid.valueStart, oid.end);
            if (Arrays.equals(oidBytes, OID_EC)) {
                return "EC";
            }
            if (Arrays.equals(oidBytes, OID_RSA)) {
                return "RSA";
            }
            if (Arrays.equals(oidBytes, OID_ED25519)) {
                return "Ed25519";
            }
            if (Arrays.equals(oidBytes, OID_ED448)) {
                return "Ed448";
            }
        } catch (Exception ignored) {
            // Fall back to trying candidate KeyFactory algorithms.
        }
        return null;
    }

    private static byte[] encodeDerTlv(int tag, byte[] content) {
        ByteArrayOutputStream out = new ByteArrayOutputStream(content.length + 6);
        out.write(tag);
        int len = content.length;
        if (len < 0x80) {
            out.write(len);
        } else if (len < 0x100) {
            out.write(0x81);
            out.write(len);
        } else if (len < 0x10000) {
            out.write(0x82);
            out.write((len >> 8) & 0xFF);
            out.write(len & 0xFF);
        } else {
            out.write(0x83);
            out.write((len >> 16) & 0xFF);
            out.write((len >> 8) & 0xFF);
            out.write(len & 0xFF);
        }
        out.write(content, 0, content.length);
        return out.toByteArray();
    }

    private static PemBlock extractFirstPrivateKeyBlock(String pem, String sourceDesc) {
        String[] labels = {"PRIVATE KEY", "RSA PRIVATE KEY", "EC PRIVATE KEY"};
        for (int i = 0; i < labels.length; i++) {
            String label = labels[i];
            String begin = "-----BEGIN " + label + "-----";
            String end = "-----END " + label + "-----";
            int startIdx = pem.indexOf(begin);
            if (startIdx < 0) {
                continue;
            }
            int bodyStart = startIdx + begin.length();
            int endIdx = pem.indexOf(end, bodyStart);
            if (endIdx < 0) {
                throw new ManagedDiscoveryConfigException(
                        ErrorKind.KEY_LOAD_FAILED,
                        "discovery_tls_key",
                        "the PEM private key block in [" + sourceDesc + "] has no END line that matches its BEGIN line"
                );
            }
            String b64 = pem.substring(bodyStart, endIdx).replaceAll("\\s+", "");
            try {
                byte[] der = Base64.getDecoder().decode(b64);
                return new PemBlock(label, der);
            } catch (IllegalArgumentException e) {
                throw new ManagedDiscoveryConfigException(
                        ErrorKind.KEY_LOAD_FAILED,
                        "discovery_tls_key",
                        "the PEM private key block in [" + sourceDesc + "] is not plain base64; an encrypted key is not supported"
                );
            }
        }
        return null;
    }

    private static boolean isLastPemBlockTruncated(byte[] pemBytes) {
        String pem = new String(pemBytes, StandardCharsets.US_ASCII);
        int begin = pem.lastIndexOf("-----BEGIN ");
        if (begin < 0) {
            return false;
        }
        int end = pem.indexOf("-----END ", begin);
        return end < 0 || pem.indexOf("-----", end + 9) < 0;
    }

    private static boolean isValidSanAscii(String raw) {
        if (raw == null || raw.isEmpty() || raw.length() > MAX_SAN_LENGTH) {
            return false;
        }
        for (int i = 0, n = raw.length(); i < n; i++) {
            char c = raw.charAt(i);
            if (c < 0x21 || c > 0x7E) {
                return false;
            }
        }
        return true;
    }

    private static DerSlice readDerAny(byte[] data, int offset, int limit) {
        if (offset + 2 > limit) {
            throw new IllegalArgumentException("truncated DER");
        }
        int tag = data[offset] & 0xFF;
        int lenByte = data[offset + 1] & 0xFF;
        int valueStart;
        int len;
        if (lenByte < 0x80) {
            len = lenByte;
            valueStart = offset + 2;
        } else {
            int numBytes = lenByte & 0x7F;
            if (numBytes == 0 || numBytes > 4 || offset + 2 + numBytes > limit) {
                throw new IllegalArgumentException("invalid DER length");
            }
            len = 0;
            for (int i = 0; i < numBytes; i++) {
                len = (len << 8) | (data[offset + 2 + i] & 0xFF);
            }
            valueStart = offset + 2 + numBytes;
        }
        int end = valueStart + len;
        if (len < 0 || end > limit) {
            throw new IllegalArgumentException("DER length out of bounds");
        }
        return new DerSlice(tag, valueStart, end);
    }

    private static DerSlice readDerTlv(byte[] data, int offset, int limit, int expectedTag) {
        DerSlice slice = readDerAny(data, offset, limit);
        if (slice.tag != expectedTag) {
            throw new IllegalArgumentException("unexpected DER tag: 0x" + Integer.toHexString(slice.tag));
        }
        return slice;
    }

    private static byte[] wrapPkcs1RsaInPkcs8(byte[] pkcs1Der) {
        byte[] version = new byte[]{0x02, 0x01, 0x00};
        byte[] octets = encodeDerTlv(0x04, pkcs1Der);
        ByteArrayOutputStream inner = new ByteArrayOutputStream(version.length + PKCS8_RSA_ALGID.length + octets.length);
        inner.write(version, 0, version.length);
        inner.write(PKCS8_RSA_ALGID, 0, PKCS8_RSA_ALGID.length);
        inner.write(octets, 0, octets.length);
        return encodeDerTlv(0x30, inner.toByteArray());
    }

    private static byte[] wrapSec1EcInPkcs8(byte[] sec1Der, String sourceDesc) {
        // SEC1 ECPrivateKey ::= SEQUENCE { version INTEGER(1), privateKey OCTET STRING, [0] EXPLICIT parameters OPTIONAL, [1] EXPLICIT publicKey OPTIONAL }
        try {
            DerSlice top = readDerTlv(sec1Der, 0, sec1Der.length, 0x30);
            DerSlice ver = readDerTlv(sec1Der, top.valueStart, top.end, 0x02);
            DerSlice privOctets = readDerTlv(sec1Der, ver.end, top.end, 0x04);
            byte[] curveOidTlv = null;
            int pos = privOctets.end;
            ByteArrayOutputStream strippedSec1Body = new ByteArrayOutputStream();
            strippedSec1Body.write(sec1Der, top.valueStart, privOctets.end - top.valueStart);
            while (pos < top.end) {
                DerSlice field = readDerAny(sec1Der, pos, top.end);
                if (field.tag == 0xA0) {
                    // [0] EXPLICIT namedCurve OID
                    curveOidTlv = Arrays.copyOfRange(sec1Der, field.valueStart, field.end);
                } else {
                    strippedSec1Body.write(sec1Der, pos, field.end - pos);
                }
                pos = field.end;
            }
            if (curveOidTlv == null) {
                throw new ManagedDiscoveryConfigException(
                        ErrorKind.KEY_LOAD_FAILED,
                        "discovery_tls_key",
                        "SEC1 EC private key missing named curve OID [" + sourceDesc + "]"
                );
            }
            byte[] ecOidTlv = encodeDerTlv(0x06, OID_EC);
            ByteArrayOutputStream algBody = new ByteArrayOutputStream(ecOidTlv.length + curveOidTlv.length);
            algBody.write(ecOidTlv, 0, ecOidTlv.length);
            algBody.write(curveOidTlv, 0, curveOidTlv.length);
            byte[] algSeq = encodeDerTlv(0x30, algBody.toByteArray());

            byte[] version = new byte[]{0x02, 0x01, 0x00};
            byte[] innerEc = encodeDerTlv(0x30, strippedSec1Body.toByteArray());
            byte[] octets = encodeDerTlv(0x04, innerEc);

            ByteArrayOutputStream pkcs8Body = new ByteArrayOutputStream(version.length + algSeq.length + octets.length);
            pkcs8Body.write(version, 0, version.length);
            pkcs8Body.write(algSeq, 0, algSeq.length);
            pkcs8Body.write(octets, 0, octets.length);
            return encodeDerTlv(0x30, pkcs8Body.toByteArray());
        } catch (ManagedDiscoveryConfigException e) {
            throw e;
        } catch (Exception e) {
            throw new ManagedDiscoveryConfigException(
                    ErrorKind.KEY_LOAD_FAILED,
                    "discovery_tls_key",
                    "failed to wrap SEC1 EC private key [" + sourceDesc + "]: it is damaged or not in SEC1 format"
            );
        }
    }

    private static final class DerSlice {
        final int end;
        final int tag;
        final int valueStart;

        DerSlice(int tag, int valueStart, int end) {
            this.tag = tag;
            this.valueStart = valueStart;
            this.end = end;
        }
    }

    private static final class PemBlock {
        final byte[] der;
        final String label;

        PemBlock(String label, byte[] der) {
            this.label = label;
            this.der = der;
        }
    }
}
