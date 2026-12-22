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
import java.io.InputStream;
import java.io.PrintWriter;
import java.io.StringWriter;
import java.math.BigInteger;
import java.nio.file.Files;
import java.nio.file.NoSuchFileException;
import java.nio.file.Path;
import java.security.KeyPairGenerator;
import java.security.NoSuchAlgorithmException;
import java.security.Principal;
import java.security.PrivateKey;
import java.security.Provider;
import java.security.PublicKey;
import java.security.Security;
import java.security.cert.CRL;
import java.security.cert.Certificate;
import java.security.cert.CertificateFactorySpi;
import java.security.cert.CertificateParsingException;
import java.security.cert.X509Certificate;
import java.security.interfaces.RSAPrivateCrtKey;
import java.util.Base64;
import java.util.Collection;
import java.util.Collections;
import java.util.Date;
import java.util.List;
import java.util.Set;

/**
 * Certificate SAN extraction, single-SAN auto-identity, explicit identity matching,
 * and PEM private key loading tests ({@code docs/tasks/R2-CLIENT.md} §2).
 */
public class LeafCertificateIdentityTest {

    private static final String AUTH_UUID = "11111111-1111-4111-8111-111111111111";

    @Rule
    public TemporaryFolder tmp = new TemporaryFolder();

    @Test
    public void testDamagedPrivateKeyFileDoesNotExposeTheKey() throws Exception {
        Path dir = tmp.newFolder("damaged-key").toPath();
        CertAndKey ca = ManagedTestPki.createCa("test-disc-ca");
        Path caPath = ca.writeCert(dir, "ca.pem");
        for (CertAndKey leaf : issueEcAndRsaLeaves(ca)) {
            String algorithm = leaf.privateKey.getAlgorithm();
            String key = leaf.keyPem();
            Path certPath = leaf.writeCert(dir, algorithm + ".pem");
            String decodeFailure = "failed to decode private key [%s]: it is damaged or this JVM does not support its algorithm";
            String[][] layouts = {
                    {"line breaks written as \\n", key.replace("\n", "\\n"), "invalid base64 in PEM private key [%s]"},
                    {"last base64 line lost", withoutLastBase64Line(key), decodeFailure},
                    {"PKCS#8 key labelled as PKCS#1", ManagedTestPki.toPem("RSA PRIVATE KEY", leaf.privateKey.getEncoded()), decodeFailure},
                    {"PKCS#8 key labelled as SEC1", ManagedTestPki.toPem("EC PRIVATE KEY", leaf.privateKey.getEncoded()),
                            "failed to wrap SEC1 EC private key [%s]: it is damaged or not in SEC1 format"},
                    {"END line lost", withoutEndLine(key), "no supported PEM private key block found in [%s]"},
            };
            for (int i = 0; i < layouts.length; i++) {
                Path keyPath = ManagedTestPki.writePem(dir, algorithm + "-" + i + ".key", layouts[i][1]);
                assertFailsWithoutKeyMaterial(
                        algorithm + ", " + layouts[i][0],
                        connectString(caPath, certPath, keyPath),
                        ErrorKind.KEY_LOAD_FAILED,
                        "tls_key",
                        layouts[i][2].replace("%s", keyPath.toString()),
                        layouts[i][1],
                        leaf
                );
            }
        }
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
                "identity=QWP-Client-1.Prod.Internal;",
                "identity=qwp-client-1.prod.internal;",
                "identity=QWP-CLIENT-1.PROD.INTERNAL;"
        };
        // The server compares the identity byte for byte and allows only the certificate's spelling.
        try (TestC5DiscoveryServer coordinator = new TestC5DiscoveryServer(server, ca, AUTH_UUID, san)) {
            for (int i = 0; i < selectors.length; i++) {
                String connectStr = "wss::addr=127.0.0.1:" + coordinator.getPort() + ";cluster=prod;authority=" + AUTH_UUID
                        + ";tls_roots=" + caPath + ";tls_cert=" + certPath + ";tls_key=" + keyPath + ";" + selectors[i];
                try (ManagedDiscoveryClient client = ManagedDiscoveryClient.fromConfig(connectStr)) {
                    Assert.assertEquals(selectors[i], san, client.resolvedIdentity());
                    ManagedDiscoveryClient.LookupResult res = client.lookupFresh(5_000L);
                    // The server has no state yet, so an accepted client gets its "no quorum" reply, not a refusal.
                    Assert.assertTrue(selectors[i] + " got " + res, res.isQuorumUnavailable());
                    Assert.assertEquals(i + 1, coordinator.lookupCount());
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
        assertConfigFails(() -> id.resolveIdentity("sender-b.test"), ErrorKind.IDENTITY_NOT_IN_CERT_SANS);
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
            String truncated = "truncated PEM certificate file [%s]";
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
                        ErrorKind.CERT_LOAD_FAILED, "tls_cert", message, layouts[i][1], leaf);
                assertFailsWithoutKeyMaterial(layout, connectString(path, certPath, keyPath),
                        ErrorKind.CERT_LOAD_FAILED, "tls_roots", message, layouts[i][1], leaf);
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

        CertAndKey[][] mismatches = {{ec, ec2}, {rsa, rsa2}, {ec, rsa}, {rsa, ec}};
        for (int i = 0; i < mismatches.length; i++) {
            CertAndKey cert = mismatches[i][0];
            CertAndKey key = mismatches[i][1];
            ManagedDiscoveryConfigException e = assertConfigFails(() -> buildContext(ca, cert, key), ErrorKind.KEY_LOAD_FAILED);
            Assert.assertEquals("tls_key", e.getDetailKey());
            Assert.assertEquals("the private key in tls_key does not match the certificate in tls_cert", e.getMessage());
        }
        Assert.assertNotNull(buildContext(ca, ec, ec));
        Assert.assertNotNull(buildContext(ca, rsa, rsa));

        KeyPairGenerator ed25519;
        try {
            ed25519 = KeyPairGenerator.getInstance("Ed25519");
        } catch (NoSuchAlgorithmException e) {
            return; // Java 8 to 14 cannot load such keys at all.
        }
        CertAndKey ed = ManagedTestPki.issueLeaf(ca, "ed", san, null, null, ed25519.generateKeyPair());
        CertAndKey ed2 = ManagedTestPki.issueLeaf(ca, "ed2", san, null, null, ed25519.generateKeyPair());
        Assert.assertNotNull(buildContext(ca, ed, ed));
        assertConfigFails(() -> buildContext(ca, ed, ed2), ErrorKind.KEY_LOAD_FAILED);
    }

    @Test
    public void testUnreadableSubjectAlternativeNamesAreNotQuoted() {
        ManagedDiscoveryConfigException e = assertConfigFails(
                () -> LeafCertificateIdentity.extractFromCertificate(new UnreadableSanCertificate()),
                ErrorKind.CERT_LOAD_FAILED
        );
        Assert.assertEquals("tls_cert", e.getDetailKey());
        Assert.assertEquals("failed to parse certificate Subject Alternative Names", e.getMessage());
        Assert.assertNull(e.getCause());
    }

    @Test
    public void testUnusableCertificateFileNamesTheDefect() throws Exception {
        Path dir = tmp.newFolder("unusable-cert").toPath();
        String cert = ManagedTestPki.createCa("test-disc-ca").certPem();
        String[][] layouts = {
                {"last base64 line lost", withoutLastBase64Line(cert), "a certificate in it is damaged"},
                {"second certificate damaged", cert + withoutLastBase64Line(cert), "a certificate in it is damaged"},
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

        String connectStr = "wss::addr=127.0.0.1:9012;cluster=prod;authority=" + AUTH_UUID
                + ";tls_roots=" + caPath + ";tls_cert=" + certPath + ";tls_key=" + keyPath + ";";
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

        String connectStr = "wss::addr=127.0.0.1:9012;cluster=prod;authority=" + AUTH_UUID
                + ";tls_roots=" + caPath + ";tls_cert=" + certPath + ";tls_key=" + keyPath + ";";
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

        String noSanConnect = "wss::addr=127.0.0.1:9012;cluster=prod;authority=" + AUTH_UUID
                + ";tls_roots=" + caPath + ";tls_cert=" + noSanPath + ";tls_key=" + noSanKey + ";";
        assertConfigFails(() -> ManagedDiscoveryClient.fromConfig(noSanConnect), ErrorKind.NO_VALID_SAN);
        assertConfigFails(() -> Sender.builder(noSanConnect), ErrorKind.NO_VALID_SAN);

        String ipOnlyConnect = "wss::addr=127.0.0.1:9012;cluster=prod;authority=" + AUTH_UUID
                + ";tls_roots=" + caPath + ";tls_cert=" + ipOnlyPath + ";tls_key=" + ipOnlyKey + ";";
        assertConfigFails(() -> ManagedDiscoveryClient.fromConfig(ipOnlyConnect), ErrorKind.NO_VALID_SAN);
        assertConfigFails(() -> Sender.builder(ipOnlyConnect), ErrorKind.NO_VALID_SAN);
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
                new String[]{uri1},
                null
        );

        Path caPath = ca.writeCert(dir, "ca.pem");
        Path certPath = multi.writeCert(dir, "multi.pem");
        Path keyPath = multi.writeKey(dir, "multi.key");

        String base = "wss::addr=127.0.0.1:9012;cluster=prod;authority=" + AUTH_UUID
                + ";tls_roots=" + caPath + ";tls_cert=" + certPath + ";tls_key=" + keyPath + ";";

        // Omitting identity fails closed with AMBIGUOUS_SAN requiring identity=<san>;.
        ManagedDiscoveryConfigException amb = assertConfigFails(
                () -> ManagedDiscoveryClient.fromConfig(base), ErrorKind.AMBIGUOUS_SAN);
        Assert.assertTrue(amb.getMessage().contains("identity="));
        assertConfigFails(() -> Sender.builder(base), ErrorKind.AMBIGUOUS_SAN);

        // Explicit matching DNS SAN succeeds.
        try (ManagedDiscoveryClient c = ManagedDiscoveryClient.fromConfig(base + "identity=" + dns1 + ";")) {
            Assert.assertEquals(dns1, c.resolvedIdentity());
        }

        // Explicit matching URI SAN succeeds.
        try (ManagedDiscoveryClient c = ManagedDiscoveryClient.fromConfig(base + "identity=" + uri1 + ";")) {
            Assert.assertEquals(uri1, c.resolvedIdentity());
        }

        // Explicit identity absent from cert SANs fails closed before opening any socket.
        assertConfigFails(
                () -> ManagedDiscoveryClient.fromConfig(base + "identity=other.prod.internal;"),
                ErrorKind.IDENTITY_NOT_IN_CERT_SANS
        );
        assertConfigFails(
                () -> Sender.builder(base + "identity=other.prod.internal;"),
                ErrorKind.IDENTITY_NOT_IN_CERT_SANS
        );

        // URI SAN matching is case-sensitive.
        assertConfigFails(
                () -> ManagedDiscoveryClient.fromConfig(base + "identity=spiffe://PROD.cluster/ns/ingest/sa/client-a;"),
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

        // Missing files fail closed and keep the I/O error, which cannot quote the content.
        ManagedDiscoveryConfigException noCert = assertConfigFails(
                () -> LeafCertificateIdentity.loadCertificateChain(dir.resolve("missing.pem").toString(), "tls_cert"),
                ErrorKind.CERT_LOAD_FAILED
        );
        Assert.assertTrue(String.valueOf(noCert.getCause()), noCert.getCause() instanceof NoSuchFileException);
        ManagedDiscoveryConfigException noKey = assertConfigFails(
                () -> LeafCertificateIdentity.loadPrivateKey(dir.resolve("missing.key").toString()),
                ErrorKind.KEY_LOAD_FAILED
        );
        Assert.assertTrue(String.valueOf(noKey.getCause()), noKey.getCause() instanceof NoSuchFileException);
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
     * Expects {@code Sender.builder(connectStr)} to fail, and searches everything the application would log.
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
        Assert.assertTrue(layout + ": the file must hold the key", hasKeyMaterial(fileContent, leaf));
        String description = expectedOption + ", " + layout;
        ManagedDiscoveryConfigException e = assertConfigFails(() -> Sender.builder(connectStr), expectedKind);
        Assert.assertEquals(description, expectedOption, e.getDetailKey());
        Assert.assertEquals(description, expectedMessage, e.getMessage());
        StringWriter trace = new StringWriter();
        e.printStackTrace(new PrintWriter(trace, true));
        Assert.assertFalse(description + ": the stack trace holds the key", hasKeyMaterial(trace.toString(), leaf));
        // Newer JDKs quote less, so an attached parse error is wrong even when it does not hold the key here.
        Assert.assertNull(description, e.getCause());
        Assert.assertEquals(description, 0, e.getSuppressed().length);
    }

    private static SSLContext buildContext(CertAndKey ca, CertAndKey cert, CertAndKey key) {
        return LeafCertificateIdentity.buildMtlsSslContext(
                Collections.singletonList(ca.cert),
                Collections.singletonList(cert.cert),
                key.privateKey
        );
    }

    private static String connectString(Path roots, Path cert, Path key) {
        return "wss::addr=127.0.0.1:9012;cluster=prod;authority=" + AUTH_UUID
                + ";tls_roots=" + roots + ";tls_cert=" + cert + ";tls_key=" + key + ";";
    }

    /**
     * True when {@code text} holds any 20 consecutive base64 characters of the private key.
     */
    private static boolean hasKeyMaterial(String text, CertAndKey leaf) {
        String base64 = Base64.getEncoder().encodeToString(leaf.privateKey.getEncoded());
        for (int i = 0; i + 20 <= base64.length(); i++) {
            if (text.contains(base64.substring(i, i + 20))) {
                return true;
            }
        }
        return false;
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
    private static class UnreadableSanCertificate extends X509Certificate {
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
}
