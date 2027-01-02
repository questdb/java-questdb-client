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

package io.questdb.client.test.cutlass.qwp.client.managed;

import io.questdb.client.Sender;
import io.questdb.client.cutlass.qwp.client.managed.CoordinatorDiscoveryConfig;
import io.questdb.client.cutlass.qwp.client.managed.LeafCertificateIdentity;
import io.questdb.client.cutlass.qwp.client.managed.ManagedDiscoveryClient;
import io.questdb.client.cutlass.qwp.client.managed.ManagedDiscoveryConfigException;
import io.questdb.client.cutlass.qwp.client.managed.ManagedDiscoveryConfigException.ErrorKind;
import io.questdb.client.test.cutlass.qwp.client.managed.ManagedTestPki.CertAndKey;
import org.junit.Assert;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;

import javax.net.ssl.SSLContext;
import javax.security.auth.x500.X500Principal;
import java.io.File;
import java.io.InputStream;
import java.io.PrintWriter;
import java.io.StringWriter;
import java.math.BigInteger;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.InvalidPathException;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.security.InvalidKeyException;
import java.security.KeyManagementException;
import java.security.KeyPairGenerator;
import java.security.KeyStoreException;
import java.security.NoSuchAlgorithmException;
import java.security.Principal;
import java.security.PrivateKey;
import java.security.Provider;
import java.security.ProviderException;
import java.security.PublicKey;
import java.security.Security;
import java.security.SignatureException;
import java.security.cert.CRL;
import java.security.cert.Certificate;
import java.security.cert.CertificateFactorySpi;
import java.security.cert.CertificateParsingException;
import java.security.cert.X509Certificate;
import java.security.interfaces.RSAPrivateCrtKey;
import java.util.Arrays;
import java.util.Base64;
import java.util.Collection;
import java.util.Collections;
import java.util.Date;
import java.util.List;
import java.util.Locale;
import java.util.Set;

/**
 * Certificate SAN extraction, single-SAN auto-identity, explicit identity matching,
 * and PEM private key loading tests ({@code docs/tasks/R2-CLIENT.md} §2).
 */
public class LeafCertificateIdentityTest {

    private static final String AUTH_UUID = "11111111-1111-4111-8111-111111111111";
    private static final boolean IS_WINDOWS = File.separatorChar == '\\';
    private static final String JVM_HINT = "; check its security providers and java.security settings";
    private static final String KEY_MISMATCH = "the private key in discovery_tls_key does not match the first certificate in discovery_tls_cert";
    private static final String NO_CHAIN = "the certificates in discovery_tls_cert do not form a chain; discovery_tls_cert takes the client certificate first,"
            + " then the certificate of its issuer, and so on, each one once";
    private static final String NO_PATH = "this JVM cannot use it as a path; one with characters outside ASCII needs a UTF-8 locale";
    private static final String NO_SAN = "the first certificate in discovery_tls_cert contains 0 valid DNS/URI SANs; it must be the client"
            + " certificate, with a DNS or URI SAN";
    private static final String UNKNOWN_IDENTITY = "the value of discovery_identity does not match any valid DNS or URI SAN of the first"
            + " certificate in discovery_tls_cert";
    private static final String UNREADABLE_CERTIFICATE = "this JVM cannot read the certificates in it: the file is damaged or in a form"
            + " the JVM does not support; keytool -printcert -v -file <file> shows the reason";

    @Rule
    public TemporaryFolder tmp = new TemporaryFolder();

    @Test
    public void testAddressThatNamesNoHostIsFoundByItsNumber() throws Exception {
        Path dir = tmp.newFolder("no-host").toPath();
        CertAndKey ca = ManagedTestPki.createCa("test-disc-ca");
        CertAndKey leaf = ManagedTestPki.issueLeaf(ca, "client", new String[]{"client.test"}, null, null);
        String good = connectString(ca.writeCert(dir, "ca.pem"), leaf.writeCert(dir, "client.pem"), leaf.writeKey(dir, "client.key"));
        String noHost = "coordinator endpoint has no valid host and port: it takes wss://host or wss://host:port; a host is an IPv4"
                + " address, an IPv6 address in brackets or a name; a name takes letters, digits, '-' and '.', no part before a dot is"
                + " empty, no part starts or ends with '-', and the last part of a name with dots starts with a letter;"
                + " a port is a number from 1 to 65535";
        String raw = good.replace("discovery=127.0.0.1:9012", "discovery=c1:9012,db.1a:9012,c3:9012");
        RuntimeException e = assertFailsWithoutSecret(raw, () -> Sender.builder(raw), null,
                "entry 2 of discovery: the last part of a name with dots must start with a letter");
        Assert.assertEquals(IllegalArgumentException.class, e.getClass());
        // A name without dots may start with a digit, as a container id does.
        Assert.assertEquals("1a", CoordinatorDiscoveryConfig.fromConnectString(good.replace("127.0.0.1", "1a")).endpoints().get(0).host());

        // Each breaks another rule of the text. Columns: the endpoint, the name in its certificate, the message.
        String[][] refused = {
                {"wss://coord_1:9012", null, noHost},
                {"wss://c1:90l2", null, noHost},
                {"wss://c1:99999999999", null, noHost},
                {"wss://2001:db8::1:9012", null, noHost},
                {"wss://10.0.0.256:9012", null, noHost},
                {"wss://c1..prod:9012", null, noHost},
                {"wss://c1-.prod:9012", null, noHost},
                {"wss://c1.1a:9012", null, noHost},
                {"wss:c1:9012", null, noHost},
                {"wss://c1:70000", null, "coordinator endpoint port out of range: 70000"},
                {"wss://c 1:9012", null, "coordinator endpoint must be a non-empty wss:// URI in printable ASCII without whitespace"},
                {"wss://c1:9012", "c 1", "expectedTlsSan must be non-empty printable ASCII without whitespace"},
        };
        for (String[] row : refused) {
            CoordinatorDiscoveryConfig.Builder builder = CoordinatorDiscoveryConfig.builder(null, null);
            for (int number = 1; number < 3; number++) {
                e = assertFailsWithoutSecret(row[0], () -> builder.addEndpoint(row[0], row[1]), null, "endpoint " + number + ": " + row[2]);
                Assert.assertEquals(IllegalArgumentException.class, e.getClass());
                if (row[1] == null) {
                    assertFailsWithoutSecret(row[0], () -> builder.addEndpoint(row[0]), null, "endpoint " + number + ": " + row[2]);
                }
                builder.addEndpoint("wss://c1:9012");
            }
        }
        for (String host : new String[]{"c1", "C-1.prod2", "10.0.0.255:1", "[::1]:65535"}) {
            Assert.assertNotNull(CoordinatorDiscoveryConfig.CoordinatorEndpoint.parse("wss://" + host, null));
        }

        for (String[] form : keyForms(leaf)) {
            String key = form[1];
            // Columns: the endpoint, the message.
            String[][] endpoints = {
                    {key, "coordinator endpoint MUST use wss:// scheme"},
                    {"https://" + key, "coordinator endpoint MUST use wss:// scheme"},
                    {"wss://" + key + '[', "invalid coordinator endpoint URI"},
                    {"wss://" + key.replaceAll("[^A-Za-z0-9]", "") + "_:9012", noHost},
            };
            for (String[] row : endpoints) {
                e = assertFailsWithoutSecret(form[0], () -> CoordinatorDiscoveryConfig.CoordinatorEndpoint.parse(row[0], null), key, row[1]);
                Assert.assertEquals(IllegalArgumentException.class, e.getClass());
            }
        }
    }

    @Test
    public void testCertificatesThatFormNoChainAreRefusedWithTheRequiredOrder() throws Exception {
        Path dir = tmp.newFolder("no-chain").toPath();
        CertAndKey ca = ManagedTestPki.createCa("test-disc-ca");
        CertAndKey other = ManagedTestPki.createCa("other-ca");
        CertAndKey sibling = ManagedTestPki.issueLeaf(ca, "sibling", null, null, null);
        CertAndKey leaf = ManagedTestPki.issueLeaf(ca, "client", new String[]{"client.test"}, null, null);
        List<X509Certificate> roots = Collections.singletonList(ca.cert);
        Assert.assertNotNull(LeafCertificateIdentity.buildMtlsSslContext(roots, Arrays.asList(leaf.cert, ca.cert), leaf.privateKey));
        String secret = keyForms(leaf)[0][1];
        CertAndKey[][] noChains = {
                {leaf, other},
                {leaf, leaf},
                {leaf, ca, ca},
                {leaf, sibling, ca},
                {leaf, ca, other},
        };
        String caPath = ca.writeCert(dir, "ca.pem").toString();
        String keyPath = leaf.writeKey(dir, "client.key").toString();
        for (int i = 0; i < noChains.length; i++) {
            StringBuilder pem = new StringBuilder();
            for (CertAndKey pair : noChains[i]) {
                pem.append(pair.certPem());
            }
            Path path = ManagedTestPki.writePem(dir, i + ".pem", pem.toString());
            assertEntryPointsRefuse("chain " + i, connectString(caPath, path, keyPath), secret, ErrorKind.CERT_LOAD_FAILED, "discovery_tls_cert", NO_CHAIN);
        }

        // The client takes the first certificate for its own, so it reports what that one lacks.
        String issuerFirst = connectString(caPath, ManagedTestPki.writePem(dir, "issuer-first.pem", ca.certPem() + leaf.certPem()), keyPath);
        assertEntryPointsRefuse("issuer first", issuerFirst, secret, ErrorKind.NO_VALID_SAN, "discovery_identity", NO_SAN);
        assertEntryPointsRefuse("issuer first, identity", issuerFirst + "discovery_identity=client.test;", secret,
                ErrorKind.IDENTITY_NOT_IN_CERT_SANS, "discovery_identity", UNKNOWN_IDENTITY);
        assertFailsWithoutSecret("issuer first, no identity check",
                () -> LeafCertificateIdentity.buildMtlsSslContext(roots, Arrays.asList(ca.cert, leaf.cert), leaf.privateKey),
                secret, ErrorKind.KEY_LOAD_FAILED, "discovery_tls_key", KEY_MISMATCH);
    }

    @Test
    public void testDamagedPrivateKeyFileDoesNotExposeTheKey() throws Exception {
        Path dir = tmp.newFolder("damaged-key").toPath();
        CertAndKey ca = ManagedTestPki.createCa("test-disc-ca");
        Path caPath = ca.writeCert(dir, "ca.pem");
        for (CertAndKey leaf : issueEcAndRsaLeaves(ca)) {
            String algorithm = leaf.privateKey.getAlgorithm();
            String key = leaf.keyPem();
            Path certPath = leaf.writeCert(dir, algorithm + ".pem");
            String decodeFailure = "failed to decode private key [%s]: it is damaged, in another format than its BEGIN line names,"
                    + " or of a kind that this client or this JVM does not support";
            String notBase64 = "the PEM private key block in [%s] is not plain base64; an encrypted key is not supported";
            String noEndLine = "the PEM private key block in [%s] has no END line that matches its BEGIN line";
            String[][] layouts = {
                    {"line breaks written as \\n", key.replace("\n", "\\n"), notBase64},
                    // The header lines of a key that OpenSSL encrypted in the format that names the algorithm.
                    {"encrypted key", key.replaceFirst("PRIVATE KEY-----\n",
                            "PRIVATE KEY-----\nProc-Type: 4,ENCRYPTED\nDEK-Info: AES-256-CBC,00\n\n"), notBase64},
                    {"last base64 line lost", withoutLastBase64Line(key), decodeFailure},
                    {"PKCS#8 key labelled as PKCS#1", ManagedTestPki.toPem("RSA PRIVATE KEY", leaf.privateKey.getEncoded()), decodeFailure},
                    {"PKCS#8 key labelled as SEC1", ManagedTestPki.toPem("EC PRIVATE KEY", leaf.privateKey.getEncoded()),
                            "failed to wrap SEC1 EC private key [%s]: it is damaged or not in SEC1 format"},
                    {"END line lost", withoutEndLine(key), noEndLine},
                    {"END line of another key", key.replace("-----END ", "-----END X "), noEndLine},
                    {"another BEGIN line", key.replace("-----BEGIN ", "-----BEGIN X "), "no supported PEM private key block found in [%s]"},
            };
            for (int i = 0; i < layouts.length; i++) {
                Path keyPath = ManagedTestPki.writePem(dir, algorithm + "-" + i + ".key", layouts[i][1]);
                assertFailsWithoutKeyMaterial(
                        algorithm + ", " + layouts[i][0],
                        connectString(caPath, certPath, keyPath),
                        ErrorKind.KEY_LOAD_FAILED,
                        "discovery_tls_key",
                        layouts[i][2].replace("%s", keyPath.toString()),
                        layouts[i][1],
                        leaf
                );
            }
        }

        // An intact key that the JVM supports and this client does not.
        CertAndKey leaf = ManagedTestPki.issueLeaf(ca, "client", new String[]{"client.test"}, null, null);
        PrivateKey dsa = KeyPairGenerator.getInstance("DSA").generateKeyPair().getPrivate();
        Path dsaPath = ManagedTestPki.writePem(dir, "dsa.key", ManagedTestPki.toPem("PRIVATE KEY", dsa.getEncoded()));
        assertEntryPointsRefuse("DSA", connectString(caPath, leaf.writeCert(dir, "client.pem"), dsaPath),
                Base64.getEncoder().encodeToString(dsa.getEncoded()), ErrorKind.KEY_LOAD_FAILED, "discovery_tls_key",
                "failed to decode private key [" + dsaPath + "]: it is damaged, in another format than its BEGIN line names,"
                        + " or of a kind that this client or this JVM does not support");
    }

    @Test
    public void testDerCertificateFileIsAccepted() throws Exception {
        CertAndKey ca = ManagedTestPki.createCa("test-disc-ca");
        Path path = tmp.newFolder("der").toPath().resolve("ca.der");
        Files.write(path, ca.cert.getEncoded());
        Assert.assertEquals(
                Collections.singletonList(ca.cert),
                LeafCertificateIdentity.loadCertificateChain(path.toString(), "tls_roots")
        );
    }

    @Test
    public void testDnsSanIsSentAsSpelledInCertificate() throws Exception {
        String san = "QWP-Client-1.Prod.Internal";
        Path dir = tmp.newFolder("dns-spelling").toPath();
        CertAndKey ca = ManagedTestPki.createCa("test-disc-ca");
        CertAndKey server = ManagedTestPki.issueLeaf(ca, "coord", new String[]{"localhost"}, null, new String[]{"127.0.0.1"});
        CertAndKey leaf = ManagedTestPki.issueLeaf(ca, "client-mixed", new String[]{san}, null, null);
        Path caPath = ca.writeCert(dir, "ca.pem");
        Path certPath = leaf.writeCert(dir, "client.pem");
        Path keyPath = leaf.writeKey(dir, "client.key");

        String[] selectors = {
                "",
                "discovery_identity=QWP-Client-1.Prod.Internal;",
                "discovery_identity=qwp-client-1.prod.internal;",
                "discovery_identity=QWP-CLIENT-1.PROD.INTERNAL;"
        };
        // The server compares the identity byte for byte and allows only the certificate's spelling.
        try (TestC5DiscoveryServer coordinator = new TestC5DiscoveryServer(server, ca, AUTH_UUID, san)) {
            for (int i = 0; i < selectors.length; i++) {
                String connectStr = "wss::discovery=127.0.0.1:" + coordinator.getPort()
                        + ";discovery_cluster=prod;discovery_authority=" + AUTH_UUID
                        + ";discovery_tls_roots=" + caPath + ";discovery_tls_cert=" + certPath + ";discovery_tls_key=" + keyPath
                        + ";" + selectors[i];
                try (ManagedDiscoveryClient client = ManagedDiscoveryClient.fromConfig(connectStr)) {
                    Assert.assertEquals(selectors[i], san, client.resolvedIdentity());
                    int before = coordinator.lookupCount();
                    ManagedDiscoveryClient.LookupResult res = client.lookupFresh(500L);
                    // The server has no state yet, so an accepted client gets its "no quorum" reply, not a refusal.
                    Assert.assertTrue(selectors[i] + " got " + res, res.isQuorumUnavailable());
                    Assert.assertTrue(selectors[i], coordinator.lookupCount() > before);
                }
            }
        }
    }

    @Test
    public void testDnsSansThatDifferOnlyInCaseNeedTheExactSpelling() throws Exception {
        CertAndKey ca = ManagedTestPki.createCa("test-disc-ca");
        CertAndKey leaf = ManagedTestPki.issueLeaf(ca, "twins", new String[]{"Sender-A.test", "sender-a.test"}, null, null);
        LeafCertificateIdentity id = LeafCertificateIdentity.extractFromCertificate(leaf.cert);

        Assert.assertEquals("Sender-A.test", id.resolveIdentity("Sender-A.test"));
        Assert.assertEquals("sender-a.test", id.resolveIdentity("sender-a.test"));
        assertConfigFails(() -> id.resolveIdentity("SENDER-A.test"), ErrorKind.AMBIGUOUS_SAN);
        assertConfigFails(() -> id.resolveIdentity(null), ErrorKind.AMBIGUOUS_SAN);
        Assert.assertEquals(UNKNOWN_IDENTITY,
                assertConfigFails(() -> id.resolveIdentity("sender-b.test"), ErrorKind.IDENTITY_NOT_IN_CERT_SANS).getMessage());
    }

    @Test
    public void testKeyInPlaceOfAnIdentityIsNotShown() throws Exception {
        Path dir = tmp.newFolder("key-as-identity").toPath();
        CertAndKey ca = ManagedTestPki.createCa("test-disc-ca");
        CertAndKey leaf = ManagedTestPki.issueLeaf(ca, "client", new String[]{"client.test"}, null, null);
        Path certPath = leaf.writeCert(dir, "client.pem");
        String good = connectString(ca.writeCert(dir, "ca.pem"), certPath, leaf.writeKey(dir, "client.key"));
        LeafCertificateIdentity id = LeafCertificateIdentity.extractFromCertificate(leaf.cert);
        // The hex of the PEM file exceeds the 256 characters of an identity.
        for (String[] form : Arrays.copyOf(keyForms(leaf), 4)) {
            String key = form[1];
            assertEntryPointsRefuse(form[0], good + "discovery_identity=" + key + ';', key, ErrorKind.IDENTITY_NOT_IN_CERT_SANS, "discovery_identity", UNKNOWN_IDENTITY);
            assertFailsWithoutSecret(form[0], () -> id.resolveIdentity(key), key, ErrorKind.IDENTITY_NOT_IN_CERT_SANS, "discovery_identity", UNKNOWN_IDENTITY);
            assertFailsWithoutSecret(form[0], () -> LeafCertificateIdentity.resolveFromPemFile(certPath.toString(), key), key,
                    ErrorKind.IDENTITY_NOT_IN_CERT_SANS, "discovery_identity", UNKNOWN_IDENTITY);
        }
    }

    @Test
    public void testKeyInPlaceOfAPathIsNotShown() throws Exception {
        Path dir = tmp.newFolder("key-as-path").toPath();
        CertAndKey ca = ManagedTestPki.createCa("test-disc-ca");
        CertAndKey leaf = ManagedTestPki.issueLeaf(ca, "client", new String[]{"client.test"}, null, null);
        String roots = ca.writeCert(dir, "ca.pem").toString();
        String cert = leaf.writeCert(dir, "client.pem").toString();
        String key = leaf.writeKey(dir, "client.key").toString();
        for (String[] form : keyForms(leaf)) {
            // The names of files have at most 255 characters.
            boolean isTooLong = form[1].length() > 255;
            if (isTooLong && IS_WINDOWS) {
                continue; // The system words this in its own language.
            }
            assertPathRefused(form[0], roots, cert, key, form[1], form[1], isTooLong ? "File name too long" : "no such file");
        }

        String secret = keyForms(leaf)[0][1];
        String euro = secret + '\u20ac';
        assertPathRefused("not ASCII", roots, cert, key, euro, secret, isPath(euro) ? "no such file" : NO_PATH);

        // Only direct calls get past the check of the connect string with these.
        String pem = leaf.keyPem();
        assertLoadersRefuse("NUL", secret + '\0', secret, NO_PATH);
        assertLoadersRefuse("null", null, null, "java.lang.NullPointerException");
        if (!IS_WINDOWS) {
            assertLoadersRefuse("line break", secret + '\n', secret, "no such file");
            assertLoadersRefuse("PEM", pem, secret.substring(0, 64), "no such file");
        }
    }

    /**
     * The files are intact. A JVM limited to the algorithms that FIPS approves has no PKCS12 key store, or one that
     * takes no key.
     */
    @Test
    public void testKeyStoreTypeIsPkcs12OrElseTheDefault() throws Exception {
        Path dir = tmp.newFolder("key-store").toPath();
        CertAndKey ca = ManagedTestPki.createCa("test-disc-ca");
        CertAndKey issuer = ManagedTestPki.issueLeaf(ca, "issuer", null, null, null);
        CertAndKey leaf = ManagedTestPki.issueLeaf(issuer, "client", new String[]{"client.test"}, null, null);
        Path cert = ManagedTestPki.writePem(dir, "client.pem", leaf.certPem() + issuer.certPem() + ca.certPem());
        String good = connectString(ca.writeCert(dir, "ca.pem"), cert, leaf.writeKey(dir, "client.key"));
        List<X509Certificate> wrongOrder = Arrays.asList(leaf.cert, ca.cert, issuer.cert);
        String secret = keyForms(leaf)[0][1];
        String notTrusted = "this JVM cannot set up the trusted certificates in a key store of type ";
        String notSet = "this JVM cannot set up the client certificate and key in a key store of type ";
        String refusal = ": java.security.KeyStoreException" + JVM_HINT;
        KeyStoreException keyFailure = new KeyStoreException(secret);
        Object[][] cases = {
                // PKCS12, the default type, the error or null, the error for certificates in the wrong order or null
                {"of the JDK", "jks", null, NO_CHAIN},
                {"of the JDK", "refusing", null, NO_CHAIN},
                {"of the JDK", "missing", notTrusted + "missing" + refusal, notTrusted + "missing" + refusal},
                {"missing", "jks", null, null},
                {"missing", "refusing", notSet + "PKCS12 or refusing" + refusal, NO_CHAIN},
                {"refusing", "jks", null, NO_CHAIN},
                {"refusing", "refusing", notSet + "PKCS12 or refusing" + refusal, NO_CHAIN},
                {"refusing", "pkcs12", notSet + "PKCS12" + refusal, NO_CHAIN},
                {"sorting", "refusing", null, null},
        };
        String defaultType = Security.getProperty("keystore.type");
        for (Object[] row : cases) {
            String name = row[0] + ", " + row[1];
            ScriptedProvider keyStores = new ScriptedProvider("none").withKeyStore("refusing", keyFailure);
            if ("missing".equals(row[0])) {
                keyStores.withFailingKeyStore().failure = new ProviderException(secret);
            } else if (!"of the JDK".equals(row[0])) {
                keyStores.withKeyStore("PKCS12", "refusing".equals(row[0]) ? keyFailure : null);
            }
            Runnable loadWrongOrder = () -> Assert.assertNotNull(LeafCertificateIdentity.buildMtlsSslContext(
                    Collections.singletonList(ca.cert), wrongOrder, leaf.privateKey));
            Security.insertProviderAt(keyStores, 1);
            try {
                Security.setProperty("keystore.type", (String) row[1]);
                if (row[2] == null) {
                    Assert.assertNotNull(name, Sender.builder(good));
                } else {
                    assertEntryPointsRefuse(name, good, secret, ErrorKind.CERT_LOAD_FAILED, null, (String) row[2]);
                }
                if (row[3] == null) {
                    loadWrongOrder.run();
                } else {
                    assertFailsWithoutSecret(name + ", wrong order", loadWrongOrder, secret, ErrorKind.CERT_LOAD_FAILED,
                            NO_CHAIN.equals(row[3]) ? "discovery_tls_cert" : null, (String) row[3]);
                }
            } finally {
                Security.setProperty("keystore.type", defaultType);
                Security.removeProvider(keyStores.getName());
            }
        }
    }

    @Test
    public void testMissingManagerFactoryIsNamedWithItsSetting() throws Exception {
        Path dir = tmp.newFolder("manager-factory").toPath();
        CertAndKey ca = ManagedTestPki.createCa("test-disc-ca");
        CertAndKey leaf = ManagedTestPki.issueLeaf(ca, "client", new String[]{"client.test"}, null, null);
        String good = connectString(ca.writeCert(dir, "ca.pem"), leaf.writeCert(dir, "client.pem"), leaf.writeKey(dir, "client.key"));
        String[][] settings = {{"ssl.KeyManagerFactory.algorithm", "key"}, {"ssl.TrustManagerFactory.algorithm", "trust"}};
        for (String[] row : settings) {
            String algorithm = Security.getProperty(row[0]);
            Security.setProperty(row[0], "Missing509");
            try {
                assertEntryPointsRefuse(row[0], good, keyForms(leaf)[0][1], ErrorKind.CERT_LOAD_FAILED, null,
                        "this JVM cannot set up the " + row[1] + " manager factory Missing509 (" + row[0]
                                + "): java.security.NoSuchAlgorithmException" + JVM_HINT);
            } finally {
                Security.setProperty(row[0], algorithm);
            }
        }
        Assert.assertNotNull(Sender.builder(good));
    }

    @Test
    public void testPathThatCannotBeReadIsNamedByItsOptionAndTheReason() throws Exception {
        Path dir = tmp.newFolder("bad-path").toPath();
        CertAndKey ca = ManagedTestPki.createCa("test-disc-ca");
        CertAndKey leaf = ManagedTestPki.issueLeaf(ca, "client", new String[]{"client.test"}, null, null);
        String roots = ca.writeCert(dir, "ca.pem").toString();
        String cert = leaf.writeCert(dir, "client.pem").toString();
        String key = leaf.writeKey(dir, "client.key").toString();
        String missing = dir.resolve("missing.pem").toString();
        assertPathRefused("missing file", roots, cert, key, missing, missing, "no such file");
        assertPathRefused("directory", roots, cert, key, dir.toString(), dir.toString(), "it is a directory");
        if (IS_WINDOWS) {
            return; // It reports the other cases with other errors.
        }
        // Without the permission to read it, the system reports that instead.
        Path lockedDir = Files.createDirectory(dir.resolve("locked"));
        Assert.assertTrue(lockedDir.toFile().setReadable(false));
        assertPathRefused("locked directory", roots, cert, key, lockedDir.toString(), lockedDir.toString(), "it is a directory");
        // On Linux this file opens, and reading its first byte fails with an I/O error.
        String unreadable = "/proc/self/mem";
        if (Files.isReadable(Paths.get(unreadable))) {
            assertPathRefused("I/O error", roots, cert, key, unreadable, unreadable, "reading its content failed with java.io.IOException");
        }
        assertPathRefused("below a file", roots, cert, key, cert + "/x", cert, "Not a directory");
        Path locked = Files.write(dir.resolve("locked.pem"), new byte[]{1});
        Assert.assertTrue(locked.toFile().setReadable(false));
        // The administrator may read every file.
        if (!Files.isReadable(locked)) {
            assertPathRefused("locked file", roots, cert, key, locked.toString(), locked.toString(), "no permission");
        }
    }

    @Test
    public void testNonX509CertificateIsRefused() throws Exception {
        CertAndKey ca = ManagedTestPki.createCa("test-disc-ca");
        String path = ca.writeCert(tmp.newFolder("non-x509").toPath(), "client.pem").toString();
        Provider foreign = new ForeignCertificateProvider();
        Security.insertProviderAt(foreign, 1);
        try {
            ManagedDiscoveryConfigException e = assertConfigFails(
                    () -> LeafCertificateIdentity.loadCertificateChain(path, "tls_cert"),
                    ErrorKind.CERT_LOAD_FAILED
            );
            Assert.assertEquals("tls_cert", e.getDetailKey());
            Assert.assertEquals("non-X.509 certificate in PEM [" + path + "]", e.getMessage());
            Assert.assertNull(e.getCause());
        } finally {
            Security.removeProvider(foreign.getName());
        }
        Assert.assertEquals(Collections.singletonList(ca.cert), LeafCertificateIdentity.loadCertificateChain(path, "tls_cert"));
    }

    @Test
    public void testPrivateKeyInCertificateFileIsNotExposed() throws Exception {
        Path dir = tmp.newFolder("key-in-cert").toPath();
        CertAndKey ca = ManagedTestPki.createCa("test-disc-ca");
        Path caPath = ca.writeCert(dir, "ca.pem");
        for (CertAndKey leaf : issueEcAndRsaLeaves(ca)) {
            String algorithm = leaf.privateKey.getAlgorithm();
            String cert = leaf.certPem();
            String key = leaf.keyPem();
            Path certPath = leaf.writeCert(dir, algorithm + ".pem");
            Path keyPath = leaf.writeKey(dir, algorithm + ".key");
            String keyFound = "failed to parse X.509 certificate PEM [%s]: it holds a private key; keep only certificates in this file";
            String truncated = "failed to parse X.509 certificate PEM [%s]: its last PEM block has no complete END line";
            String[][] layouts = {
                    {"key with the first line break lost", key.replaceFirst("\n", ""), keyFound},
                    {"key", key, keyFound},
                    {"key, certificate", key + cert, keyFound},
                    {"certificate, key", cert + key, keyFound},
                    {"key on one line", onOneLine(key, ""), keyFound},
                    {"key on one line with spaces", onOneLine(key, " "), keyFound},
                    {"key with line breaks written as \\n", key.replace("\n", "\\n"), keyFound},
                    {"key with only its END line on a new line", onOneLine(key, "").replace("-----END", "\n-----END"), keyFound},
                    {"key without BEGIN line", key.substring(key.indexOf('\n') + 1), keyFound},
                    {"key without END line", withoutEndLine(key), truncated},
                    {"key without END line, certificate", withoutEndLine(key) + cert, keyFound},
                    {"certificate, key without END line", cert + withoutEndLine(key), truncated},
                    {"certificate, key, each on one line with spaces", onOneLine(cert, " ") + onOneLine(key, " "), keyFound},
                    {"key, certificate, each on one line with spaces", onOneLine(key, " ") + onOneLine(cert, " "), keyFound},
                    {"certificate, key, each on one line", onOneLine(cert, "") + onOneLine(key, ""), keyFound},
                    {"key, certificate, each on one line", onOneLine(key, "") + onOneLine(cert, ""), keyFound},
                    {"certificate, key, line breaks written as \\n", cert.replace("\n", "\\n") + '\n' + key.replace("\n", "\\n") + '\n', keyFound},
                    {"key, certificate, line breaks written as \\n", key.replace("\n", "\\n") + '\n' + cert.replace("\n", "\\n") + '\n', keyFound},
                    {"key with line breaks written as \\n, certificate", key.replace("\n", "\\n") + '\n' + cert, keyFound},
                    {"certificate, key with the first line break lost", cert + key.replaceFirst("\n", ""), keyFound},
                    {"certificate without last line break, key on one line", cert.trim() + onOneLine(key, " "), keyFound},
                    {"certificate, algorithm-labelled key with the first line break lost",
                            cert + ManagedTestPki.toPem(algorithm + " PRIVATE KEY", leaf.privateKey.getEncoded()).replaceFirst("\n", ""), keyFound},
            };
            for (int i = 0; i < layouts.length; i++) {
                Path path = ManagedTestPki.writePem(dir, algorithm + "-" + i + ".pem", layouts[i][1]);
                String message = layouts[i][2].replace("%s", path.toString());
                String layout = algorithm + ", " + layouts[i][0];
                assertFailsWithoutKeyMaterial(layout, connectString(caPath, path, keyPath),
                        ErrorKind.CERT_LOAD_FAILED, "discovery_tls_cert", message, layouts[i][1], leaf);
                assertFailsWithoutKeyMaterial(layout, connectString(path, certPath, keyPath),
                        ErrorKind.CERT_LOAD_FAILED, "discovery_tls_roots", message, layouts[i][1], leaf);
            }
        }
    }

    @Test
    public void testPrivateKeyMustMatchCertificate() throws Exception {
        CertAndKey ca = ManagedTestPki.createCa("test-disc-ca");
        String[] san = {"client.test"};
        CertAndKey ec = ManagedTestPki.issueLeaf(ca, "ec", san, null, null);
        CertAndKey ec2 = ManagedTestPki.issueLeaf(ca, "ec2", san, null, null);
        CertAndKey rsa = ManagedTestPki.issueLeaf(ca, "rsa", san, null, null, true);
        CertAndKey rsa2 = ManagedTestPki.issueLeaf(ca, "rsa2", san, null, null, true);

        KeyPairGenerator rsa4096 = KeyPairGenerator.getInstance("RSA");
        rsa4096.initialize(4096);
        CertAndKey longRsa = ManagedTestPki.issueLeaf(ca, "rsa4096", san, null, null, rsa4096.generateKeyPair());
        KeyPairGenerator p384 = KeyPairGenerator.getInstance("EC");
        p384.initialize(384);
        CertAndKey longEc = ManagedTestPki.issueLeaf(ca, "ec384", san, null, null, p384.generateKeyPair());

        assertKeysDoNotMatch(ca, ec, ec2);
        assertKeysDoNotMatch(ca, rsa, rsa2);
        assertKeysDoNotMatch(ca, ec, rsa);
        // The JDK reports a signature of the wrong length with an exception, not with false.
        assertKeysDoNotMatch(ca, rsa, longRsa);
        assertKeysDoNotMatch(ca, ec, longEc);
        for (CertAndKey pair : new CertAndKey[]{ec, longEc, rsa, longRsa}) {
            Assert.assertNotNull(buildContext(ca, pair, pair));
        }

        KeyPairGenerator ed25519;
        try {
            ed25519 = KeyPairGenerator.getInstance("Ed25519");
        } catch (NoSuchAlgorithmException e) {
            return; // Java 8 to 14 cannot load such keys at all.
        }
        CertAndKey ed = ManagedTestPki.issueLeaf(ca, "ed", san, null, null, ed25519.generateKeyPair());
        CertAndKey ed2 = ManagedTestPki.issueLeaf(ca, "ed2", san, null, null, ed25519.generateKeyPair());
        CertAndKey ed448 = ManagedTestPki.issueLeaf(ca, "ed448", san, null, null, KeyPairGenerator.getInstance("Ed448").generateKeyPair());
        Assert.assertNotNull(buildContext(ca, ed, ed));
        Assert.assertNotNull(buildContext(ca, ed448, ed448));
        assertKeysDoNotMatch(ca, ed, ed2);
        assertKeysDoNotMatch(ca, ed, ed448);
        assertKeysDoNotMatch(ca, ed, rsa);
    }

    @Test
    public void testProviderErrorsAreNotQuoted() throws Exception {
        Path dir = tmp.newFolder("provider-errors").toPath();
        CertAndKey ca = ManagedTestPki.createCa("test-disc-ca");
        CertAndKey leaf = ManagedTestPki.issueLeaf(ca, "client", new String[]{"client.test"}, null, null);
        String good = connectString(ca.writeCert(dir, "ca.pem"), leaf.writeCert(dir, "client.pem"), leaf.writeKey(dir, "client.key"));
        String secret = keyForms(leaf)[0][1];
        String unchecked = "cannot check that the private key in discovery_tls_key matches the certificate in discovery_tls_cert: ";
        ScriptedProvider provider = new ScriptedProvider("SHA256withECDSA").withTlsContext();
        Security.insertProviderAt(provider, 1);
        try {
            // Only a certificate that refuses the good signature shows a mismatch.
            Object[][] signatures = {
                    {"sign", new SignatureException(secret), unchecked + "java.security.SignatureException"},
                    {"sign", new ProviderException(secret), unchecked + "java.security.ProviderException"},
                    {"initVerify", new InvalidKeyException(secret), KEY_MISMATCH},
                    {"initVerify", new ProviderException(secret), unchecked + "java.security.ProviderException"},
                    {"verify", new SignatureException(secret), KEY_MISMATCH},
                    {"verify", new ProviderException(secret), unchecked + "java.security.ProviderException"},
                    // Without an error, verify() answers false.
                    {"none", null, KEY_MISMATCH},
            };
            for (Object[] row : signatures) {
                provider.failingStep = (String) row[0];
                provider.failure = (Exception) row[1];
                assertEntryPointsRefuse(row[0] + ", " + row[2], good, secret, ErrorKind.KEY_LOAD_FAILED, "discovery_tls_key", (String) row[2]);
            }

            provider.isSignatureGood = true;
            provider.failingStep = "initContext";
            for (Exception failure : new Exception[]{new KeyManagementException(secret), new ProviderException(secret)}) {
                provider.failure = failure;
                assertEntryPointsRefuse(failure.getClass().getName(), good, secret, ErrorKind.CERT_LOAD_FAILED, null,
                        "this JVM cannot set up the TLSv1.3 context: " + failure.getClass().getName() + JVM_HINT);
            }
        } finally {
            Security.removeProvider(provider.getName());
        }
        Assert.assertNotNull(Sender.builder(good));

        // Errors before the certificate comes into play: no provider signs with such a key, or knows its algorithm.
        String[][] keys = {{"EC", "java.security.InvalidKeyException"}, {secret, "java.security.NoSuchAlgorithmException"}};
        for (String[] row : keys) {
            assertFailsWithoutSecret(
                    row[1],
                    () -> LeafCertificateIdentity.buildMtlsSslContext(
                            Collections.singletonList(ca.cert), Collections.singletonList(leaf.cert), new UnusableKey(row[0])),
                    secret, ErrorKind.KEY_LOAD_FAILED, "discovery_tls_key", unchecked + row[1]
            );
        }
    }

    /**
     * The JDK refuses such certificates when it reads the file, other providers do not.
     */
    @Test
    public void testUnreadableCertificateNamesAreReported() throws Exception {
        CertAndKey ca = ManagedTestPki.createCa("test-disc-ca");
        CertAndKey leaf = ManagedTestPki.issueLeaf(ca, "client", new String[]{"client.test"}, null, null);
        String secret = keyForms(leaf)[0][1];
        for (boolean isIssuer : new boolean[]{true, false}) {
            X509Certificate nameless = new UnreadableSanCertificate(null) {
                @Override
                public X500Principal getIssuerX500Principal() {
                    return nameOrFail(isIssuer);
                }

                @Override
                public PublicKey getPublicKey() {
                    return leaf.cert.getPublicKey();
                }

                @Override
                public X500Principal getSubjectX500Principal() {
                    return nameOrFail(!isIssuer);
                }

                private X500Principal nameOrFail(boolean isFailing) {
                    if (isFailing) {
                        throw new IllegalArgumentException(secret);
                    }
                    return ca.cert.getSubjectX500Principal();
                }
            };
            for (List<X509Certificate> chain : Arrays.asList(
                    Collections.singletonList(nameless), Arrays.asList(nameless, ca.cert), Arrays.asList(leaf.cert, nameless))) {
                assertFailsWithoutSecret(chain.size() + " certificates, issuer " + isIssuer,
                        () -> LeafCertificateIdentity.buildMtlsSslContext(Collections.singletonList(ca.cert), chain, leaf.privateKey),
                        secret, ErrorKind.CERT_LOAD_FAILED, "discovery_tls_cert",
                        "this JVM cannot read the issuer or subject name of a certificate in discovery_tls_cert");
            }
        }
    }

    @Test
    public void testUnreadableSubjectAlternativeNamesAreNotQuoted() {
        ManagedDiscoveryConfigException e = assertConfigFails(
                () -> LeafCertificateIdentity.extractFromCertificate(new UnreadableSanCertificate(null)),
                ErrorKind.CERT_LOAD_FAILED
        );
        Assert.assertEquals("discovery_tls_cert", e.getDetailKey());
        Assert.assertEquals("failed to parse certificate Subject Alternative Names", e.getMessage());
        Assert.assertNull(e.getCause());
    }

    @Test
    public void testUnusableCertificateFileNamesTheDefect() throws Exception {
        Path dir = tmp.newFolder("unusable-cert").toPath();
        String cert = ManagedTestPki.createCa("test-disc-ca").certPem();
        String incomplete = "its last PEM block has no complete END line";
        String[][] layouts = {
                {"END line lost", withoutEndLine(cert), incomplete},
                {"first dash of the END line lost", cert.replace("-----END", "----END"), incomplete},
                {"last dash of the END line lost", cert.trim().substring(0, cert.trim().length() - 1), incomplete},
                {"last base64 line lost", withoutLastBase64Line(cert), UNREADABLE_CERTIFICATE},
                {"second certificate damaged", cert + withoutLastBase64Line(cert), UNREADABLE_CERTIFICATE},
                {"certificate next to a public key", cert + ManagedTestPki.toPem("PUBLIC KEY", ManagedTestPki.createCa("other").cert.getPublicKey().getEncoded()),
                        UNREADABLE_CERTIFICATE},
                {"text", "not a certificate\n", "it holds no PEM certificate block"},
                // PKCS#7 signed data with an empty certificate list: the JDK returns no certificates and no error.
                {"empty PKCS#7", "-----BEGIN PKCS7-----\nMCMGCSqGSIb3DQEHAqAWMBQCAQExADALBgkqhkiG9w0BBwExAA==\n-----END PKCS7-----\n",
                        "it holds no PEM certificate block"},
        };
        for (int i = 0; i < layouts.length; i++) {
            Path path = ManagedTestPki.writePem(dir, i + ".pem", layouts[i][1]);
            ManagedDiscoveryConfigException e = assertConfigFails(
                    () -> LeafCertificateIdentity.loadCertificateChain(path.toString(), "tls_roots"),
                    ErrorKind.CERT_LOAD_FAILED
            );
            Assert.assertEquals(layouts[i][0], "tls_roots", e.getDetailKey());
            Assert.assertEquals(
                    layouts[i][0],
                    "failed to parse X.509 certificate PEM [" + path + "]: " + layouts[i][2],
                    e.getMessage()
            );
            Assert.assertNull(layouts[i][0], e.getCause());
        }
    }

    @Test
    public void testSingleDnsSanAutoSelectedWithCertificateSpelling() throws Exception {
        Path dir = tmp.newFolder("single-dns").toPath();
        CertAndKey ca = ManagedTestPki.createCa("test-disc-ca");
        CertAndKey leaf = ManagedTestPki.issueLeaf(
                ca,
                "client-mixed",
                new String[]{"QWP-Client-1.Prod.Internal"},
                null,
                null
        );

        Path caPath = ca.writeCert(dir, "ca.pem");
        Path certPath = leaf.writeCert(dir, "client.pem");
        Path keyPath = leaf.writeKey(dir, "client.key");

        LeafCertificateIdentity id = LeafCertificateIdentity.extractFromCertificate(leaf.cert);
        Assert.assertEquals("QWP-Client-1.Prod.Internal", id.resolveIdentity(null));
        Assert.assertEquals("QWP-Client-1.Prod.Internal", LeafCertificateIdentity.resolveFromPemFile(certPath.toString(), null));

        String connectStr = "wss::discovery=127.0.0.1:9012;discovery_cluster=prod;discovery_authority=" + AUTH_UUID
                + ";discovery_tls_roots=" + caPath + ";discovery_tls_cert=" + certPath + ";discovery_tls_key=" + keyPath + ";";
        try (ManagedDiscoveryClient client = ManagedDiscoveryClient.fromConfig(connectStr)) {
            Assert.assertEquals("QWP-Client-1.Prod.Internal", client.resolvedIdentity());
        }
        // Sender.builder also succeeds at config time without opening any socket.
        Assert.assertNotNull(Sender.builder(connectStr));
    }

    @Test
    public void testSingleUriSanSpiffeAutoSelectedExactCase() throws Exception {
        Path dir = tmp.newFolder("single-uri").toPath();
        CertAndKey ca = ManagedTestPki.createCa("test-disc-ca");
        String spiffe = "spiffe://prod.cluster/ns/Ingest/sa/QwpSender-1";
        CertAndKey leaf = ManagedTestPki.issueLeaf(ca, "spiffe-client", null, new String[]{spiffe}, null);

        Path caPath = ca.writeCert(dir, "ca.pem");
        Path certPath = leaf.writeCert(dir, "client.pem");
        Path keyPath = leaf.writeKey(dir, "client.key");

        LeafCertificateIdentity id = LeafCertificateIdentity.extractFromCertificate(leaf.cert);
        Assert.assertEquals(spiffe, id.resolveIdentity(null));

        String connectStr = "wss::discovery=127.0.0.1:9012;discovery_cluster=prod;discovery_authority=" + AUTH_UUID
                + ";discovery_tls_roots=" + caPath + ";discovery_tls_cert=" + certPath + ";discovery_tls_key=" + keyPath + ";";
        try (ManagedDiscoveryClient client = ManagedDiscoveryClient.fromConfig(connectStr)) {
            Assert.assertEquals(spiffe, client.resolvedIdentity());
        }
    }

    @Test
    public void testZeroSanCertFailsClosedAtConfigTime() throws Exception {
        Path dir = tmp.newFolder("zero-san").toPath();
        CertAndKey ca = ManagedTestPki.createCa("test-disc-ca");
        CertAndKey noSan = ManagedTestPki.issueLeaf(ca, "no-san-client", null, null, null);
        CertAndKey ipOnlySan = ManagedTestPki.issueLeaf(ca, "ip-only-client", null, null, new String[]{"127.0.0.1"});

        Path caPath = ca.writeCert(dir, "ca.pem");
        Path noSanPath = noSan.writeCert(dir, "no-san.pem");
        Path noSanKey = noSan.writeKey(dir, "no-san.key");
        Path ipOnlyPath = ipOnlySan.writeCert(dir, "ip-only.pem");
        Path ipOnlyKey = ipOnlySan.writeKey(dir, "ip-only.key");

        String noSanConnect = "wss::discovery=127.0.0.1:9012;discovery_cluster=prod;discovery_authority=" + AUTH_UUID
                + ";discovery_tls_roots=" + caPath + ";discovery_tls_cert=" + noSanPath + ";discovery_tls_key=" + noSanKey + ";";
        assertEntryPointsRefuse("no SAN", noSanConnect, null, ErrorKind.NO_VALID_SAN, "discovery_identity", NO_SAN);

        String ipOnlyConnect = "wss::discovery=127.0.0.1:9012;discovery_cluster=prod;discovery_authority=" + AUTH_UUID
                + ";discovery_tls_roots=" + caPath + ";discovery_tls_cert=" + ipOnlyPath + ";discovery_tls_key=" + ipOnlyKey + ";";
        assertEntryPointsRefuse("IP SAN", ipOnlyConnect, null, ErrorKind.NO_VALID_SAN, "discovery_identity", NO_SAN);
    }

    @Test
    public void testTwoSanCertRequiresExplicitIdentityAndVerifiesMembership() throws Exception {
        Path dir = tmp.newFolder("two-san").toPath();
        CertAndKey ca = ManagedTestPki.createCa("test-disc-ca");
        String dns1 = "client-a.prod.internal";
        String uri1 = "spiffe://prod.cluster/ns/ingest/sa/client-a";
        CertAndKey multi = ManagedTestPki.issueLeaf(
                ca,
                "multi-san",
                new String[]{dns1},
                // The second one exceeds the longest name that the client accepts. Its length is in the
                // path: newer JDKs refuse to parse a certificate with a host longer than 253 characters.
                new String[]{uri1, "spiffe://prod.cluster/" + String.format("%01028d", 0)},
                null
        );

        Path caPath = ca.writeCert(dir, "ca.pem");
        Path certPath = multi.writeCert(dir, "multi.pem");
        Path keyPath = multi.writeKey(dir, "multi.key");

        String base = "wss::discovery=127.0.0.1:9012;discovery_cluster=prod;discovery_authority=" + AUTH_UUID
                + ";discovery_tls_roots=" + caPath + ";discovery_tls_cert=" + certPath + ";discovery_tls_key=" + keyPath + ";";

        // Omitting identity fails closed with AMBIGUOUS_SAN requiring identity=<san>;.
        assertEntryPointsRefuse("two SANs", base, null, ErrorKind.AMBIGUOUS_SAN, "discovery_identity",
                "the first certificate in discovery_tls_cert contains 2 valid DNS/URI SANs; explicit discovery_identity=<san>; is required");

        // Explicit matching DNS SAN succeeds.
        try (ManagedDiscoveryClient c = ManagedDiscoveryClient.fromConfig(base + "discovery_identity=" + dns1 + ";")) {
            Assert.assertEquals(dns1, c.resolvedIdentity());
        }

        // Explicit matching URI SAN succeeds.
        try (ManagedDiscoveryClient c = ManagedDiscoveryClient.fromConfig(base + "discovery_identity=" + uri1 + ";")) {
            Assert.assertEquals(uri1, c.resolvedIdentity());
        }

        // Explicit identity absent from cert SANs fails closed before opening any socket.
        assertConfigFails(
                () -> ManagedDiscoveryClient.fromConfig(base + "discovery_identity=other.prod.internal;"),
                ErrorKind.IDENTITY_NOT_IN_CERT_SANS
        );
        assertConfigFails(
                () -> Sender.builder(base + "discovery_identity=other.prod.internal;"),
                ErrorKind.IDENTITY_NOT_IN_CERT_SANS
        );

        // URI SAN matching is case-sensitive.
        assertConfigFails(
                () -> ManagedDiscoveryClient.fromConfig(base + "discovery_identity=spiffe://PROD.cluster/ns/ingest/sa/client-a;"),
                ErrorKind.IDENTITY_NOT_IN_CERT_SANS
        );
    }

    @Test
    public void testRsaPkcs8AndPkcs1KeyLoadingAndMtlsSslContext() throws Exception {
        Path dir = tmp.newFolder("rsa-keys").toPath();
        CertAndKey ca = ManagedTestPki.createCa("test-rsa-ca");
        CertAndKey rsaLeaf = ManagedTestPki.issueLeaf(
                ca, "rsa-client", new String[]{"rsa-client.prod.internal"}, null, null, true
        );

        Path caPath = ca.writeCert(dir, "ca.pem");
        Path certPath = rsaLeaf.writeCert(dir, "rsa.pem");
        Path pkcs8KeyPath = rsaLeaf.writeKey(dir, "rsa-pkcs8.key");
        Path pkcs1KeyPath = ManagedTestPki.writePem(
                dir, "rsa-pkcs1.key", ManagedTestPki.toPkcs1RsaPem((RSAPrivateCrtKey) rsaLeaf.privateKey)
        );

        PrivateKey k8 = LeafCertificateIdentity.loadPrivateKey(pkcs8KeyPath.toString());
        PrivateKey k1 = LeafCertificateIdentity.loadPrivateKey(pkcs1KeyPath.toString());
        Assert.assertEquals("RSA", k8.getAlgorithm());
        Assert.assertEquals("RSA", k1.getAlgorithm());

        SSLContext ctx8 = LeafCertificateIdentity.buildMtlsSslContext(
                caPath.toString(), certPath.toString(), pkcs8KeyPath.toString());
        SSLContext ctx1 = LeafCertificateIdentity.buildMtlsSslContext(
                caPath.toString(), certPath.toString(), pkcs1KeyPath.toString());
        Assert.assertNotNull(ctx8);
        Assert.assertNotNull(ctx1);
    }

    private static ManagedDiscoveryConfigException assertConfigFails(Runnable action, ErrorKind expected) {
        try {
            action.run();
            Assert.fail("expected ManagedDiscoveryConfigException(" + expected + ")");
            return null;
        } catch (ManagedDiscoveryConfigException e) {
            Assert.assertEquals("unexpected error kind: " + e.getMessage(), expected, e.getErrorKind());
            return e;
        }
    }

    /**
     * Expects {@code action} to fail with exactly {@code message}, and searches everything an application would log,
     * causes and suppressed exceptions included, for 20 consecutive characters of {@code secret} in any letter case.
     */
    static RuntimeException assertFailsWithoutSecret(String name, Runnable action, String secret, String message) {
        RuntimeException thrown = null;
        try {
            action.run();
        } catch (RuntimeException e) {
            thrown = e;
        }
        Assert.assertNotNull(name + ": expected a failure", thrown);
        StringWriter trace = new StringWriter();
        thrown.printStackTrace(new PrintWriter(trace, true));
        Assert.assertFalse(name + ": the stack trace holds the secret", hasPartOf(trace.toString(), secret));
        Assert.assertEquals(name, message, thrown.getMessage());
        // An attached error is wrong even when it does not hold the secret here: other JDKs quote more.
        Assert.assertNull(name, thrown.getCause());
        Assert.assertEquals(name, 0, thrown.getSuppressed().length);
        return thrown;
    }

    static void assertFailsWithoutSecret(
            String name,
            Runnable action,
            String secret,
            ErrorKind kind,
            String detailKey,
            String message
    ) {
        RuntimeException e = assertFailsWithoutSecret(name, action, secret, message);
        Assert.assertEquals(name, ManagedDiscoveryConfigException.class, e.getClass());
        Assert.assertEquals(name, kind, ((ManagedDiscoveryConfigException) e).getErrorKind());
        Assert.assertEquals(name, detailKey, ((ManagedDiscoveryConfigException) e).getDetailKey());
    }

    /**
     * True when {@code text} holds any 20 consecutive characters of {@code secret}, or all of a shorter one.
     */
    static boolean hasPartOf(String text, String secret) {
        if (secret == null) {
            return false;
        }
        String lowerText = text.toLowerCase(Locale.ROOT);
        String lowerSecret = secret.toLowerCase(Locale.ROOT);
        int length = Math.min(20, lowerSecret.length());
        for (int i = 0; i + length <= lowerSecret.length(); i++) {
            if (lowerText.contains(lowerSecret.substring(i, i + length))) {
                return true;
            }
        }
        return false;
    }

    static String hex(byte[] bytes) {
        StringBuilder sb = new StringBuilder();
        for (byte b : bytes) {
            sb.append(String.format("%02x", b));
        }
        return sb.toString();
    }

    /**
     * The private key in the forms in which people and tools hold one. Columns: name, text.
     */
    static String[][] keyForms(CertAndKey pair) {
        byte[] der = pair.privateKey.getEncoded();
        byte[] pem = pair.keyPem().getBytes(StandardCharsets.US_ASCII);
        return new String[][]{
                {"base64", Base64.getEncoder().encodeToString(der)},
                {"base64url", Base64.getUrlEncoder().withoutPadding().encodeToString(der)},
                {"hex", hex(der)},
                {"base64 of the PEM file", Base64.getEncoder().encodeToString(pem)},
                {"hex of the PEM file", hex(pem)},
        };
    }

    private static void assertEntryPointsRefuse(
            String name,
            String connectStr,
            String secret,
            ErrorKind kind,
            String detailKey,
            String message
    ) {
        assertFailsWithoutSecret("builder, " + name, () -> Sender.builder(connectStr), secret, kind, detailKey, message);
        assertFailsWithoutSecret("fromConfig, " + name, () -> Sender.fromConfig(connectStr), secret, kind, detailKey, message);
        assertFailsWithoutSecret("managedDiscovery, " + name,
                () -> Sender.builder(Sender.Transport.WEBSOCKET).managedDiscovery(connectStr), secret, kind, detailKey, message);
        assertFailsWithoutSecret("discovery client, " + name,
                () -> ManagedDiscoveryClient.fromConfig(connectStr), secret, kind, detailKey, message);
        assertFailsWithoutSecret("discovery config, " + name,
                () -> CoordinatorDiscoveryConfig.fromConnectString(connectStr), secret, kind, detailKey, message);
    }

    /**
     * Expects {@code Sender.builder(connectStr)} to fail without showing the key that a file holds.
     */
    private static void assertFailsWithoutKeyMaterial(
            String layout,
            String connectStr,
            ErrorKind expectedKind,
            String expectedOption,
            String expectedMessage,
            String fileContent,
            CertAndKey leaf
    ) {
        String key = keyForms(leaf)[0][1];
        Assert.assertTrue(layout + ": the file must hold the key", hasPartOf(fileContent, key));
        assertFailsWithoutSecret(expectedOption + ", " + layout, () -> Sender.builder(connectStr), key,
                expectedKind, expectedOption, expectedMessage);
    }

    /**
     * Expects each certificate to be refused with the key of the other one.
     */
    private static void assertKeysDoNotMatch(CertAndKey ca, CertAndKey one, CertAndKey other) {
        String name = one.cert.getSubjectX500Principal() + " and " + other.cert.getSubjectX500Principal();
        assertFailsWithoutSecret(name, () -> buildContext(ca, one, other), keyForms(other)[0][1],
                ErrorKind.KEY_LOAD_FAILED, "discovery_tls_key", KEY_MISMATCH);
        assertFailsWithoutSecret(name + ", swapped", () -> buildContext(ca, other, one), keyForms(one)[0][1],
                ErrorKind.KEY_LOAD_FAILED, "discovery_tls_key", KEY_MISMATCH);
    }

    /**
     * Gives {@code value} to the functions that read a file.
     */
    private static void assertLoadersRefuse(String name, String value, String secret, String reason) {
        assertFailsWithoutSecret("key loader, " + name, () -> LeafCertificateIdentity.loadPrivateKey(value), secret,
                ErrorKind.KEY_LOAD_FAILED, "discovery_tls_key", readFailure("discovery_tls_key", reason));
        for (String option : new String[]{"discovery_tls_roots", "discovery_tls_cert"}) {
            assertFailsWithoutSecret("certificate loader, " + name, () -> LeafCertificateIdentity.loadCertificateChain(value, option), secret,
                    ErrorKind.CERT_LOAD_FAILED, option, readFailure(option, reason));
        }
        assertFailsWithoutSecret("identity loader, " + name, () -> LeafCertificateIdentity.resolveFromPemFile(value, null), secret,
                ErrorKind.CERT_LOAD_FAILED, "discovery_tls_cert", readFailure("discovery_tls_cert", reason));
        assertFailsWithoutSecret("context loader, " + name, () -> LeafCertificateIdentity.buildMtlsSslContext(value, value, value), secret,
                ErrorKind.CERT_LOAD_FAILED, "discovery_tls_roots", readFailure("discovery_tls_roots", reason));
    }

    /**
     * Gives {@code value} to each option that takes a path, while the other two name good files, and to the loaders.
     */
    private static void assertPathRefused(
            String name,
            String roots,
            String cert,
            String key,
            String value,
            String secret,
            String reason
    ) {
        assertEntryPointsRefuse(name, connectString(value, cert, key), secret,
                ErrorKind.CERT_LOAD_FAILED, "discovery_tls_roots", readFailure("discovery_tls_roots", reason));
        assertEntryPointsRefuse(name, connectString(roots, value, key), secret,
                ErrorKind.CERT_LOAD_FAILED, "discovery_tls_cert", readFailure("discovery_tls_cert", reason));
        assertEntryPointsRefuse(name, connectString(roots, cert, value), secret,
                ErrorKind.KEY_LOAD_FAILED, "discovery_tls_key", readFailure("discovery_tls_key", reason));
        assertLoadersRefuse(name, value, secret, reason);
    }

    private static SSLContext buildContext(CertAndKey ca, CertAndKey cert, CertAndKey key) {
        return LeafCertificateIdentity.buildMtlsSslContext(
                Collections.singletonList(ca.cert),
                Collections.singletonList(cert.cert),
                key.privateKey
        );
    }

    private static String connectString(Object roots, Object cert, Object key) {
        return "wss::discovery=127.0.0.1:9012;discovery_cluster=prod;discovery_authority=" + AUTH_UUID
                + ";discovery_tls_roots=" + roots + ";discovery_tls_cert=" + cert + ";discovery_tls_key=" + key + ";";
    }

    /**
     * False when the JVM's locale has no encoding for a character of {@code value}.
     */
    private static boolean isPath(String value) {
        try {
            Paths.get(value);
            return true;
        } catch (InvalidPathException e) {
            return false;
        }
    }

    private static CertAndKey[] issueEcAndRsaLeaves(CertAndKey ca) throws Exception {
        String[] san = {"client.test"};
        return new CertAndKey[]{
                ManagedTestPki.issueLeaf(ca, "ec", san, null, null),
                ManagedTestPki.issueLeaf(ca, "rsa", san, null, null, true)
        };
    }

    private static String onOneLine(String pem, String separator) {
        return pem.trim().replace("\n", separator) + '\n';
    }

    private static String readFailure(String option, String reason) {
        return "failed to read the file that " + option + " names: " + reason + "; " + option
                + " takes a file path (its value is not shown, it may be a key)";
    }

    private static String withoutEndLine(String pem) {
        return pem.substring(0, pem.indexOf("-----END"));
    }

    private static String withoutLastBase64Line(String pem) {
        int end = pem.indexOf("\n-----END");
        return pem.substring(0, pem.lastIndexOf('\n', end - 1)) + pem.substring(end);
    }

    private static class ForeignCertificate extends Certificate {
        private ForeignCertificate() {
            super("foreign");
        }

        @Override
        public byte[] getEncoded() {
            return new byte[0];
        }

        @Override
        public PublicKey getPublicKey() {
            return null;
        }

        @Override
        public String toString() {
            return "foreign certificate";
        }

        @Override
        public void verify(PublicKey key) {
        }

        @Override
        public void verify(PublicKey key, String sigProvider) {
        }
    }

    private static class ForeignCertificateFactory extends CertificateFactorySpi {
        @Override
        public CRL engineGenerateCRL(InputStream inStream) {
            return null;
        }

        @Override
        public Collection<? extends CRL> engineGenerateCRLs(InputStream inStream) {
            return Collections.emptyList();
        }

        @Override
        public Certificate engineGenerateCertificate(InputStream inStream) {
            return new ForeignCertificate();
        }

        @Override
        public Collection<? extends Certificate> engineGenerateCertificates(InputStream inStream) {
            return Collections.singletonList(new ForeignCertificate());
        }
    }

    /**
     * A security provider whose X.509 factory returns certificates of another type; the JDK's own never does.
     */
    private static class ForeignCertificateProvider extends Provider {
        @SuppressWarnings("deprecation")
        private ForeignCertificateProvider() {
            super("ForeignCertificate", 1.0, "test");
            putService(new Service(this, "CertificateFactory", "X.509", ForeignCertificateFactory.class.getName(), null, null) {
                @Override
                public Object newInstance(Object constructorParameter) {
                    return new ForeignCertificateFactory();
                }
            });
        }
    }

    /**
     * A certificate from a security provider that reports damaged SANs; the JDK's own provider ignores them.
     */
    static class UnreadableSanCertificate extends X509Certificate {
        private final RuntimeException uncheckedFailure;

        /**
         * @param uncheckedFailure what a defective provider throws, or null for the error that the API names
         */
        UnreadableSanCertificate(RuntimeException uncheckedFailure) {
            this.uncheckedFailure = uncheckedFailure;
        }

        @Override
        public void checkValidity() {
        }

        @Override
        public void checkValidity(Date date) {
        }

        @Override
        public int getBasicConstraints() {
            return -1;
        }

        @Override
        public Set<String> getCriticalExtensionOIDs() {
            return null;
        }

        @Override
        public byte[] getEncoded() {
            return new byte[0];
        }

        @Override
        public byte[] getExtensionValue(String oid) {
            return null;
        }

        @Override
        public Principal getIssuerDN() {
            return null;
        }

        @Override
        public boolean[] getIssuerUniqueID() {
            return null;
        }

        @Override
        public boolean[] getKeyUsage() {
            return null;
        }

        @Override
        public Set<String> getNonCriticalExtensionOIDs() {
            return null;
        }

        @Override
        public Date getNotAfter() {
            return null;
        }

        @Override
        public Date getNotBefore() {
            return null;
        }

        @Override
        public PublicKey getPublicKey() {
            return null;
        }

        @Override
        public BigInteger getSerialNumber() {
            return null;
        }

        @Override
        public String getSigAlgName() {
            return null;
        }

        @Override
        public String getSigAlgOID() {
            return null;
        }

        @Override
        public byte[] getSigAlgParams() {
            return null;
        }

        @Override
        public byte[] getSignature() {
            return null;
        }

        @Override
        public Collection<List<?>> getSubjectAlternativeNames() throws CertificateParsingException {
            if (uncheckedFailure != null) {
                throw uncheckedFailure;
            }
            throw new CertificateParsingException("content of the file");
        }

        @Override
        public Principal getSubjectDN() {
            return null;
        }

        @Override
        public boolean[] getSubjectUniqueID() {
            return null;
        }

        @Override
        public byte[] getTBSCertificate() {
            return null;
        }

        @Override
        public int getVersion() {
            return 3;
        }

        @Override
        public boolean hasUnsupportedCriticalExtension() {
            return false;
        }

        @Override
        public String toString() {
            return "certificate with unreadable SANs";
        }

        @Override
        public void verify(PublicKey key) {
        }

        @Override
        public void verify(PublicKey key, String sigProvider) {
        }
    }

    /**
     * A private key without the data that a signature needs.
     */
    private static class UnusableKey implements PrivateKey {
        private final String algorithm;

        private UnusableKey(String algorithm) {
            this.algorithm = algorithm;
        }

        @Override
        public String getAlgorithm() {
            return algorithm;
        }

        @Override
        public byte[] getEncoded() {
            return null;
        }

        @Override
        public String getFormat() {
            return null;
        }
    }
}
