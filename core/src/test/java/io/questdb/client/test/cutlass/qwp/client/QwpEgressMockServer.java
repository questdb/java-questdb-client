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

package io.questdb.client.test.cutlass.qwp.client;

import io.questdb.client.cutlass.qwp.client.QwpEgressMsgKind;
import io.questdb.client.cutlass.qwp.protocol.QwpConstants;
import io.questdb.client.test.cutlass.qwp.websocket.TestWebSocketServer;
import org.junit.Assert;

import java.io.IOException;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Function;
import java.util.function.ToIntFunction;

/**
 * Egress endpoint that advertises the given {@code SERVER_INFO} capabilities,
 * records every {@code QUERY_REQUEST} it receives, and answers each with the
 * frames a test-supplied {@link Responder} builds from it. A responder that
 * returns null drops the connection instead, the way a node that dies
 * mid-query does. Like a real server, it stamps the QWP version the upgrade
 * negotiated, see {@link #setAdvertisedQwpVersion}, on every frame it sends,
 * and ends the {@code RESULT_END}, {@code EXEC_DONE} or {@code QUERY_ERROR} of a
 * request that carries {@code QUERY_FLAG_SERVICE_ACCOUNT} with the account the
 * request runs as after it, see {@link #setServiceAccountReporter}. After that,
 * it ends the {@code QUERY_ERROR} of a request that carries
 * {@code QUERY_FLAG_VARIABLES} with where the error lies, see
 * {@link #setErrorSourceReporter}.
 */
public final class QwpEgressMockServer implements AutoCloseable {
    // offset of the version byte in the QWP message header
    private static final int HEADER_OFFSET_VERSION = 4;
    private final AtomicReference<Throwable> failure = new AtomicReference<>();
    private final List<QwpEgressFrames.QueryRequest> requests = new CopyOnWriteArrayList<>();
    private final TestWebSocketServer server;
    // where the error of a request that carries variables lies: outside them,
    // unless a test says otherwise
    private volatile Function<QwpEgressFrames.QueryRequest, Byte> errorSourceReporter = r -> QwpEgressMsgKind.ERROR_SOURCE_SQL;
    // the service account a request runs as after it, null for none: the one it
    // names, unless a test says otherwise
    private volatile Function<QwpEgressFrames.QueryRequest, String> serviceAccountReporter = r -> r.serviceAccount;

    public QwpEgressMockServer(int capabilities, Responder responder) throws IOException, InterruptedException {
        this(capabilities, 0, responder);
    }

    /**
     * As {@link #QwpEgressMockServer(int, Responder)}, naming {@code qwpVersion}
     * as the negotiated QWP version from the first upgrade on, see
     * {@link #setAdvertisedQwpVersion}.
     */
    public QwpEgressMockServer(int capabilities, int qwpVersion, Responder responder) throws IOException, InterruptedException {
        server = new TestWebSocketServer(new TestWebSocketServer.WebSocketServerHandler() {
            @Override
            public void onBinaryMessage(TestWebSocketServer.ClientHandler client, byte[] data) {
                if (data.length == 0 || data[0] != QwpEgressMsgKind.QUERY_REQUEST) {
                    return;
                }
                QwpEgressFrames.QueryRequest request = null;
                byte[][] frames;
                try {
                    request = QwpEgressFrames.parseQueryRequest(data);
                    requests.add(request);
                    frames = responder.respond(request);
                } catch (Throwable th) {
                    // A broken request or responder must fail the test, not hang it.
                    failure.compareAndSet(null, th);
                    frames = null;
                }
                if (frames == null) {
                    client.close();
                    return;
                }
                try {
                    for (byte[] frame : frames) {
                        frame[HEADER_OFFSET_VERSION] = (byte) client.getQwpVersion();
                        client.sendBinary(reportErrorSource(request, reportServiceAccount(request, frame)));
                    }
                } catch (IOException e) {
                    // surfaces to the client as a transport error
                }
            }
        });
        server.setSendServerInfo(true);
        server.setCapabilities(capabilities);
        server.setAdvertisedQwpVersion(qwpVersion);
        server.start();
        Assert.assertTrue(server.awaitStart(5, TimeUnit.SECONDS));
    }

    /**
     * Fails when parsing a request or building an answer threw on the server.
     */
    public void assertNoFailure() {
        Throwable th = failure.get();
        if (th != null) {
            throw new AssertionError("mock egress server failed", th);
        }
    }

    @Override
    public void close() {
        server.close();
    }

    public String getAddress() {
        return "localhost:" + server.getPort();
    }

    public List<QwpEgressFrames.QueryRequest> getRequests() {
        return requests;
    }

    /**
     * Number of WebSocket upgrades the server completed: the initial connect
     * and each reconnect.
     */
    public int handshakeCount() {
        return server.handshakeCount();
    }

    /**
     * Blocks up to {@code timeout} for the {@code X-QWP-Max-Version} value of
     * the next upgrade request, "" when it carried none.
     */
    public String pollMaxVersionRequest(long timeout, TimeUnit unit) throws InterruptedException {
        return server.pollMaxVersionRequest(timeout, unit);
    }

    /**
     * Names {@code version} as the negotiated QWP version on new upgrades, in
     * {@code X-QWP-Version}, and stamps it on every frame of those connections;
     * 0 names none, which clients read as version 1. See
     * {@link TestWebSocketServer#setAdvertisedQwpVersion}.
     */
    public void setAdvertisedQwpVersion(int version) {
        server.setAdvertisedQwpVersion(version);
    }

    /**
     * Decides every new egress upgrade from its {@code Authorization} header: a
     * positive return is the HTTP status the server rejects the upgrade with;
     * see {@link TestWebSocketServer#setAuthorizationValidator}. Null removes it.
     */
    public void setAuthorizationValidator(ToIntFunction<String> validator) {
        server.setAuthorizationValidator(validator);
    }

    /**
     * Runs {@code hook} on each connection right before the server sends
     * {@code SERVER_INFO}; see {@link TestWebSocketServer#setBeforeServerInfoHook}.
     */
    public void setBeforeServerInfoHook(Runnable hook) {
        server.setBeforeServerInfoHook(hook);
    }

    /**
     * Decides the {@code error_source} trailer of the {@code QUERY_ERROR} of a
     * request that carries {@code QUERY_FLAG_VARIABLES}: by default
     * {@code ERROR_SOURCE_SQL}. A null reporter sends the frames as the
     * responder built them, for a test of frames that lack the trailer.
     */
    public void setErrorSourceReporter(Function<QwpEgressFrames.QueryRequest, Byte> reporter) {
        this.errorSourceReporter = reporter;
    }

    /**
     * While set, the server drops every new egress connection before the
     * upgrade completes, so connects and failover reconnects fail.
     */
    public void setRejectUpgrades(boolean isRejecting) {
        server.setRejectReadUpgrade(isRejecting);
    }

    /**
     * Decides the service account the {@code service_account} trailer reports
     * for a request that carries {@code QUERY_FLAG_SERVICE_ACCOUNT}: the
     * account the connection runs as after it, null or "" for the user. By
     * default the one the request names, as after a query that neither assumes
     * nor leaves an account. A null reporter sends the frames as the responder
     * built them, for a test of frames that lack the trailer.
     */
    public void setServiceAccountReporter(Function<QwpEgressFrames.QueryRequest, String> reporter) {
        this.serviceAccountReporter = reporter;
    }

    private byte[] reportErrorSource(QwpEgressFrames.QueryRequest request, byte[] frame) {
        final Function<QwpEgressFrames.QueryRequest, Byte> reporter = errorSourceReporter;
        if (reporter == null
                || !request.has(QwpEgressMsgKind.QUERY_FLAG_VARIABLES)
                || frame.length <= QwpConstants.HEADER_SIZE
                || frame[QwpConstants.HEADER_SIZE] != QwpEgressMsgKind.QUERY_ERROR) {
            return frame;
        }
        return QwpEgressFrames.appendErrorSource(frame, reporter.apply(request));
    }

    private byte[] reportServiceAccount(QwpEgressFrames.QueryRequest request, byte[] frame) {
        final Function<QwpEgressFrames.QueryRequest, String> reporter = serviceAccountReporter;
        if (reporter == null || !request.has(QwpEgressMsgKind.QUERY_FLAG_SERVICE_ACCOUNT) || frame.length <= QwpConstants.HEADER_SIZE) {
            return frame;
        }
        byte kind = frame[QwpConstants.HEADER_SIZE];
        if (kind != QwpEgressMsgKind.RESULT_END && kind != QwpEgressMsgKind.EXEC_DONE && kind != QwpEgressMsgKind.QUERY_ERROR) {
            return frame;
        }
        return QwpEgressFrames.appendServiceAccount(frame, reporter.apply(request));
    }

    @FunctionalInterface
    public interface Responder {
        /**
         * Returns the frames that answer {@code request}, or null to drop the
         * connection.
         */
        byte[][] respond(QwpEgressFrames.QueryRequest request);
    }
}
