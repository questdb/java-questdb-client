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

import javax.net.ssl.KeyManager;
import javax.net.ssl.SSLContextSpi;
import javax.net.ssl.SSLEngine;
import javax.net.ssl.SSLServerSocketFactory;
import javax.net.ssl.SSLSessionContext;
import javax.net.ssl.SSLSocketFactory;
import javax.net.ssl.TrustManager;
import java.security.InvalidKeyException;
import java.security.KeyManagementException;
import java.security.PrivateKey;
import java.security.Provider;
import java.security.PublicKey;
import java.security.SecureRandom;
import java.security.SignatureException;
import java.security.SignatureSpi;

/**
 * A security provider with scripted signatures, key stores and TLS contexts, for the errors that the JDK's own never
 * report. Services it does not have come from the JDK.
 */
final class ScriptedProvider extends Provider {
    String failingStep;
    Exception failure;
    boolean isSignatureGood;

    @SuppressWarnings("deprecation")
    ScriptedProvider(String signatureAlgorithm) {
        super("Scripted", 1.0, "test");
        putService(new Service(this, "Signature", signatureAlgorithm, ScriptedSignature.class.getName(), null, null) {
            @Override
            public Object newInstance(Object constructorParameter) {
                return new ScriptedSignature();
            }
        });
    }

    /**
     * Adds a PKCS12 key store that fails with {@link #failure} as soon as someone asks for it.
     */
    ScriptedProvider withFailingKeyStore() {
        putService(new Service(this, "KeyStore", "PKCS12", "none", null, null) {
            @Override
            public Object newInstance(Object constructorParameter) {
                throw (RuntimeException) failure;
            }
        });
        return this;
    }

    ScriptedProvider withTlsContext() {
        putService(new Service(this, "SSLContext", "TLSv1.3", ScriptedSslContextSpi.class.getName(), null, null) {
            @Override
            public Object newInstance(Object constructorParameter) {
                return new ScriptedSslContextSpi(null) {
                    @Override
                    protected void engineInit(KeyManager[] km, TrustManager[] tm, SecureRandom sr) throws KeyManagementException {
                        runStep("initContext", KeyManagementException.class);
                    }
                };
            }
        });
        return this;
    }

    private <E extends Exception> void runStep(String step, Class<E> checked) throws E {
        if (step.equals(failingStep)) {
            if (failure instanceof RuntimeException) {
                throw (RuntimeException) failure;
            }
            throw checked.cast(failure);
        }
    }

    /**
     * A TLS context without engines and sessions, which hands out the sockets of a given factory.
     */
    static class ScriptedSslContextSpi extends SSLContextSpi {
        private final SSLSocketFactory socketFactory;

        ScriptedSslContextSpi(SSLSocketFactory socketFactory) {
            this.socketFactory = socketFactory;
        }

        @Override
        protected SSLEngine engineCreateSSLEngine() {
            throw new UnsupportedOperationException();
        }

        @Override
        protected SSLEngine engineCreateSSLEngine(String host, int port) {
            throw new UnsupportedOperationException();
        }

        @Override
        protected SSLSessionContext engineGetClientSessionContext() {
            return null;
        }

        @Override
        protected SSLSessionContext engineGetServerSessionContext() {
            return null;
        }

        @Override
        protected SSLServerSocketFactory engineGetServerSocketFactory() {
            throw new UnsupportedOperationException();
        }

        @Override
        protected SSLSocketFactory engineGetSocketFactory() {
            return socketFactory;
        }

        @Override
        protected void engineInit(KeyManager[] km, TrustManager[] tm, SecureRandom sr) throws KeyManagementException {
        }
    }

    private class ScriptedSignature extends SignatureSpi {
        @Override
        @SuppressWarnings("deprecation")
        protected Object engineGetParameter(String param) {
            return null;
        }

        @Override
        protected void engineInitSign(PrivateKey privateKey) {
        }

        @Override
        protected void engineInitVerify(PublicKey publicKey) throws InvalidKeyException {
            runStep("initVerify", InvalidKeyException.class);
        }

        @Override
        @SuppressWarnings("deprecation")
        protected void engineSetParameter(String param, Object value) {
        }

        @Override
        protected byte[] engineSign() throws SignatureException {
            runStep("sign", SignatureException.class);
            return new byte[]{1};
        }

        @Override
        protected void engineUpdate(byte b) {
        }

        @Override
        protected void engineUpdate(byte[] b, int off, int len) {
        }

        @Override
        protected boolean engineVerify(byte[] sigBytes) throws SignatureException {
            runStep("verify", SignatureException.class);
            return isSignatureGood;
        }
    }
}
