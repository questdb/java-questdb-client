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
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.KeyPairGenerator;
import java.security.NoSuchAlgorithmException;
import java.security.PrivateKey;
import java.security.interfaces.RSAPrivateCrtKey;
import java.util.Collections;

/**
 * Certificate SAN extraction, single-SAN auto-identity, explicit identity matching,
 * and PEM private key loading tests ({@code docs/tasks/R2-CLIENT.md} §2).
 */
public class LeafCertificateIdentityTest {

    private static final String AUTH_UUID = "11111111-1111-4111-8111-111111111111";

    @Rule
    public TemporaryFolder tmp = new TemporaryFolder();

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
    public void testUnparsableCertificateMessageDoesNotQuoteTheFile() throws Exception {
        CertAndKey ca = ManagedTestPki.createCa("test-disc-ca");
        CertAndKey leaf = ManagedTestPki.issueLeaf(ca, "client", new String[]{"client.test"}, null, null);
        // The whole key on one line: JDKs that report the header line report the key with it.
        String[] files = {leaf.keyPem(), leaf.keyPem().replace("\n", "") + "\n"};
        for (int i = 0; i < files.length; i++) {
            Path path = ManagedTestPki.writePem(tmp.newFolder("key-as-cert-" + i).toPath(), "client.pem", files[i]);
            ManagedDiscoveryConfigException e = assertConfigFails(
                    () -> LeafCertificateIdentity.loadCertificateChain(path.toString(), "tls_cert"),
                    ErrorKind.CERT_LOAD_FAILED
            );
            Assert.assertEquals("failed to parse X.509 certificate PEM [" + path + "]", e.getMessage());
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

        // Missing files fail closed.
        assertConfigFails(
                () -> LeafCertificateIdentity.loadCertificateChain(dir.resolve("missing.pem").toString(), "tls_cert"),
                ErrorKind.CERT_LOAD_FAILED
        );
        assertConfigFails(
                () -> LeafCertificateIdentity.loadPrivateKey(dir.resolve("missing.key").toString()),
                ErrorKind.KEY_LOAD_FAILED
        );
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

    private static SSLContext buildContext(CertAndKey ca, CertAndKey cert, CertAndKey key) {
        return LeafCertificateIdentity.buildMtlsSslContext(
                Collections.singletonList(ca.cert),
                Collections.singletonList(cert.cert),
                key.privateKey
        );
    }
}
