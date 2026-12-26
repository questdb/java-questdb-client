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

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.math.BigInteger;
import java.net.InetAddress;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.GeneralSecurityException;
import java.security.KeyPair;
import java.security.KeyPairGenerator;
import java.security.PrivateKey;
import java.security.SecureRandom;
import java.security.Signature;
import java.security.cert.CertificateFactory;
import java.security.cert.X509Certificate;
import java.security.interfaces.RSAPrivateCrtKey;
import java.security.spec.ECGenParameterSpec;
import java.text.SimpleDateFormat;
import java.util.Base64;
import java.util.Date;
import java.util.Locale;
import java.util.TimeZone;
import java.util.concurrent.atomic.AtomicLong;

/**
 * Pure-JDK ASN.1/DER X.509 v3 PKI generator for tests (no internal {@code sun.security.x509}
 * APIs, zero external dependencies, works identically on JDK 8 through JDK 25 and with rustls).
 */
public final class ManagedTestPki {

    private static final AtomicLong SERIAL = new AtomicLong(1000L);
    private static final SecureRandom RNG = new SecureRandom();

    // AlgorithmIdentifier SEQUENCE { OID ecdsa-with-SHA256 (1.2.840.10045.4.3.2) }
    private static final byte[] ALG_ECDSA_SHA256 = derSeq(
            derOid(new byte[]{0x2A, (byte) 0x86, 0x48, (byte) 0xCE, 0x3D, 0x04, 0x03, 0x02})
    );
    // AlgorithmIdentifier SEQUENCE { OID sha256WithRSAEncryption (1.2.840.113549.1.1.11), NULL }
    private static final byte[] ALG_RSA_SHA256 = derSeq(
            derOid(new byte[]{0x2A, (byte) 0x86, 0x48, (byte) 0x86, (byte) 0xF7, 0x0D, 0x01, 0x01, 0x0B}),
            new byte[]{0x05, 0x00}
    );

    private static final byte[] OID_CN = new byte[]{0x55, 0x04, 0x03};
    private static final byte[] OID_BASIC_CONSTRAINTS = new byte[]{0x55, 0x1D, 0x13};
    private static final byte[] OID_KEY_USAGE = new byte[]{0x55, 0x1D, 0x0F};
    private static final byte[] OID_EXT_KEY_USAGE = new byte[]{0x55, 0x1D, 0x25};
    private static final byte[] OID_SUBJECT_ALT_NAME = new byte[]{0x55, 0x1D, 0x11};
    private static final byte[] OID_EKU_SERVER_AUTH = new byte[]{0x2B, 0x06, 0x01, 0x05, 0x05, 0x07, 0x03, 0x01};
    private static final byte[] OID_EKU_CLIENT_AUTH = new byte[]{0x2B, 0x06, 0x01, 0x05, 0x05, 0x07, 0x03, 0x02};

    private ManagedTestPki() {
    }

    public static CertAndKey createCa(String commonName) throws GeneralSecurityException {
        KeyPair kp = generateEcKeyPair();
        byte[] name = derName(commonName);
        byte[] extBasic = derExtension(OID_BASIC_CONSTRAINTS, true, derSeq(new byte[]{0x01, 0x01, (byte) 0xFF}));
        byte[] extKu = derExtension(OID_KEY_USAGE, true, derBitString(new byte[]{0x06}, 1)); // keyCertSign + cRLSign + digitalSignature -> 0x86
        byte[] extKuReal = derExtension(OID_KEY_USAGE, true, derBitString(new byte[]{(byte) 0x86}, 1));
        byte[] extensions = derExplicit(3, derSeq(extBasic, extKuReal));
        byte[] certDer = signCertificate(kp, name, kp.getPublic().getEncoded(), name, extensions, true);
        return new CertAndKey(parseX509(certDer), certDer, kp.getPrivate());
    }

    public static CertAndKey issueLeaf(
            CertAndKey ca,
            String commonName,
            String[] dnsSans,
            String[] uriSans,
            String[] ipSans
    ) throws GeneralSecurityException {
        return issueLeaf(ca, commonName, dnsSans, uriSans, ipSans, false);
    }

    public static CertAndKey issueLeaf(
            CertAndKey ca,
            String commonName,
            String[] dnsSans,
            String[] uriSans,
            String[] ipSans,
            boolean useRsaKey
    ) throws GeneralSecurityException {
        return issueLeaf(ca, commonName, dnsSans, uriSans, ipSans, useRsaKey ? generateRsaKeyPair() : generateEcKeyPair());
    }

    public static CertAndKey issueLeaf(
            CertAndKey ca,
            String commonName,
            String[] dnsSans,
            String[] uriSans,
            String[] ipSans,
            KeyPair leafKp
    ) throws GeneralSecurityException {
        byte[] issuerName = ca.cert.getSubjectX500Principal().getEncoded();
        byte[] subjectName = derName(commonName);

        ByteArrayOutputStream extList = new ByteArrayOutputStream();
        writeBytes(extList, derExtension(OID_BASIC_CONSTRAINTS, true, derSeq()));
        writeBytes(extList, derExtension(OID_KEY_USAGE, true, derBitString(new byte[]{(byte) 0xA0}, 5)));
        writeBytes(extList, derExtension(OID_EXT_KEY_USAGE, false, derSeq(
                derOid(OID_EKU_SERVER_AUTH),
                derOid(OID_EKU_CLIENT_AUTH)
        )));

        ByteArrayOutputStream sanEntries = new ByteArrayOutputStream();
        if (dnsSans != null) {
            for (int i = 0; i < dnsSans.length; i++) {
                writeBytes(sanEntries, derTlv(0x82, dnsSans[i].getBytes(StandardCharsets.US_ASCII)));
            }
        }
        if (uriSans != null) {
            for (int i = 0; i < uriSans.length; i++) {
                writeBytes(sanEntries, derTlv(0x86, uriSans[i].getBytes(StandardCharsets.US_ASCII)));
            }
        }
        if (ipSans != null) {
            for (int i = 0; i < ipSans.length; i++) {
                try {
                    byte[] addr = InetAddress.getByName(ipSans[i]).getAddress();
                    writeBytes(sanEntries, derTlv(0x87, addr));
                } catch (IOException e) {
                    throw new IllegalArgumentException("invalid IP SAN: " + ipSans[i], e);
                }
            }
        }
        if (sanEntries.size() > 0) {
            writeBytes(extList, derExtension(OID_SUBJECT_ALT_NAME, false, derTlv(0x30, sanEntries.toByteArray())));
        }

        byte[] extensions = derExplicit(3, derTlv(0x30, extList.toByteArray()));
        boolean caIsEc = "EC".equalsIgnoreCase(ca.privateKey.getAlgorithm());
        byte[] certDer = signCertificate(
                new KeyPair(ca.cert.getPublicKey(), ca.privateKey),
                issuerName,
                leafKp.getPublic().getEncoded(),
                subjectName,
                extensions,
                caIsEc
        );
        return new CertAndKey(parseX509(certDer), certDer, leafKp.getPrivate());
    }

    public static String toPem(String label, byte[] der) {
        String b64 = Base64.getMimeEncoder(64, new byte[]{'\n'}).encodeToString(der);
        return "-----BEGIN " + label + "-----\n" + b64 + "\n-----END " + label + "-----\n";
    }

    public static String toPkcs1RsaPem(RSAPrivateCrtKey key) {
        byte[] der = derSeq(
                derInt(BigInteger.ZERO),
                derInt(key.getModulus()),
                derInt(key.getPublicExponent()),
                derInt(key.getPrivateExponent()),
                derInt(key.getPrimeP()),
                derInt(key.getPrimeQ()),
                derInt(key.getPrimeExponentP()),
                derInt(key.getPrimeExponentQ()),
                derInt(key.getCrtCoefficient())
        );
        return toPem("RSA PRIVATE KEY", der);
    }

    public static Path writePem(Path dir, String name, String pem) throws IOException {
        Path p = dir.resolve(name);
        Files.write(p, pem.getBytes(StandardCharsets.US_ASCII));
        return p;
    }

    private static KeyPair generateEcKeyPair() throws GeneralSecurityException {
        KeyPairGenerator kpg = KeyPairGenerator.getInstance("EC");
        kpg.initialize(new ECGenParameterSpec("secp256r1"), RNG);
        return kpg.generateKeyPair();
    }

    private static KeyPair generateRsaKeyPair() throws GeneralSecurityException {
        KeyPairGenerator kpg = KeyPairGenerator.getInstance("RSA");
        kpg.initialize(2048, RNG);
        return kpg.generateKeyPair();
    }

    private static X509Certificate parseX509(byte[] der) throws GeneralSecurityException {
        CertificateFactory cf = CertificateFactory.getInstance("X.509");
        return (X509Certificate) cf.generateCertificate(new ByteArrayInputStream(der));
    }

    private static byte[] signCertificate(
            KeyPair signer,
            byte[] issuerDer,
            byte[] subjectPublicKeyInfoDer,
            byte[] subjectDer,
            byte[] extensionsExplicit,
            boolean ecSigner
    ) throws GeneralSecurityException {
        byte[] algId = ecSigner ? ALG_ECDSA_SHA256 : ALG_RSA_SHA256;
        long now = System.currentTimeMillis();
        byte[] validity = derSeq(
                derUtcTime(new Date(now - 3_600_000L)),
                derUtcTime(new Date(now + 86_400_000L * 365L))
        );
        byte[] tbs = derSeq(
                derExplicit(0, derInt(BigInteger.valueOf(2))), // v3
                derInt(BigInteger.valueOf(SERIAL.getAndIncrement())),
                algId,
                issuerDer,
                validity,
                subjectDer,
                subjectPublicKeyInfoDer,
                extensionsExplicit
        );
        Signature sig = Signature.getInstance(ecSigner ? "SHA256withECDSA" : "SHA256withRSA");
        sig.initSign(signer.getPrivate(), RNG);
        sig.update(tbs);
        byte[] sigBytes = sig.sign();
        return derSeq(tbs, algId, derBitString(sigBytes, 0));
    }

    private static byte[] derBitString(byte[] bytes, int unusedBits) {
        byte[] body = new byte[bytes.length + 1];
        body[0] = (byte) unusedBits;
        System.arraycopy(bytes, 0, body, 1, bytes.length);
        return derTlv(0x03, body);
    }

    private static byte[] derExplicit(int tagNumber, byte[] inner) {
        return derTlv(0xA0 | tagNumber, inner);
    }

    private static byte[] derExtension(byte[] oidBytes, boolean critical, byte[] valueDer) {
        if (critical) {
            return derSeq(derOid(oidBytes), new byte[]{0x01, 0x01, (byte) 0xFF}, derTlv(0x04, valueDer));
        }
        return derSeq(derOid(oidBytes), derTlv(0x04, valueDer));
    }

    private static byte[] derInt(BigInteger value) {
        return derTlv(0x02, value.toByteArray());
    }

    private static byte[] derName(String cn) {
        byte[] attr = derSeq(derOid(OID_CN), derTlv(0x0C, cn.getBytes(StandardCharsets.UTF_8)));
        byte[] rdn = derTlv(0x31, attr);
        return derSeq(rdn);
    }

    private static byte[] derOid(byte[] oidValue) {
        return derTlv(0x06, oidValue);
    }

    private static byte[] derSeq(byte[]... parts) {
        ByteArrayOutputStream out = new ByteArrayOutputStream();
        for (int i = 0; i < parts.length; i++) {
            writeBytes(out, parts[i]);
        }
        return derTlv(0x30, out.toByteArray());
    }

    private static byte[] derTlv(int tag, byte[] content) {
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

    private static byte[] derUtcTime(Date date) {
        SimpleDateFormat fmt = new SimpleDateFormat("yyMMddHHmmss'Z'", Locale.ROOT);
        fmt.setTimeZone(TimeZone.getTimeZone("UTC"));
        return derTlv(0x17, fmt.format(date).getBytes(StandardCharsets.US_ASCII));
    }

    private static void writeBytes(ByteArrayOutputStream out, byte[] b) {
        out.write(b, 0, b.length);
    }

    public static final class CertAndKey {
        public final X509Certificate cert;
        public final byte[] certDer;
        public final PrivateKey privateKey;

        CertAndKey(X509Certificate cert, byte[] certDer, PrivateKey privateKey) {
            this.cert = cert;
            this.certDer = certDer;
            this.privateKey = privateKey;
        }

        public String certPem() {
            return toPem("CERTIFICATE", certDer);
        }

        public String keyPem() {
            return toPem("PRIVATE KEY", privateKey.getEncoded());
        }

        public Path writeCert(Path dir, String fileName) throws IOException {
            return writePem(dir, fileName, certPem());
        }

        public Path writeKey(Path dir, String fileName) throws IOException {
            return writePem(dir, fileName, keyPem());
        }
    }
}
