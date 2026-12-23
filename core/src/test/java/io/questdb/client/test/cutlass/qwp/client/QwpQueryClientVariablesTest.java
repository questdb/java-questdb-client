/*******************************************************************************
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

import io.questdb.client.Query;
import io.questdb.client.QueryException;
import io.questdb.client.QuestDB;
import io.questdb.client.cutlass.qwp.client.QwpColumnBatch;
import io.questdb.client.cutlass.qwp.client.QwpColumnBatchHandler;
import io.questdb.client.cutlass.qwp.client.QwpEgressMsgKind;
import io.questdb.client.cutlass.qwp.client.QwpQueryClient;
import io.questdb.client.cutlass.qwp.client.QwpQueryOptions;
import io.questdb.client.cutlass.qwp.client.WebSocketResponse;
import io.questdb.client.cutlass.qwp.protocol.QwpConstants;
import io.questdb.client.test.tools.TestUtils;
import org.junit.Assert;
import org.junit.Test;

import java.io.IOException;

/**
 * The variables a query declares outside its SQL text,
 * {@link QwpEgressMsgKind#QUERY_FLAG_VARIABLES}: a query that declares them
 * carries them after the service account on a version 3 connection to a server
 * that advertises {@link QwpEgressMsgKind#CAP_QUERY_FLAGS}, fails before it is
 * sent to any other server, which would run it without them, and learns from
 * the {@code error_source} trailer of its {@code QUERY_ERROR} whether the error
 * lies in them. The questdb repo checks the same against a live server.
 */
public class QwpQueryClientVariablesTest {
    private static final int CAPABILITIES = QwpEgressMsgKind.CAP_QUERY_FLAGS
            | QwpEgressMsgKind.CAP_QUERY_DETAILS
            | QwpEgressMsgKind.CAP_QUERY_TIMEOUT;
    // fails with an error the mock server says lies in the SQL text
    private static final String IN_SQL = "SELECT nope";
    // fails with an error the mock server says lies in the variables
    private static final String IN_VARIABLES = "SELECT @bad";
    private static final String SELECT = "SELECT @lo";
    private static final String VARIABLES = "@lo := 10, @sym := 's\u00e9rvice_\u20ac_\uD834\uDD1E'";

    @Test
    public void testErrorSourceReachesTheFacade() throws Exception {
        // Completion.await() throws a QueryException whose position points into
        // the text the error source names
        TestUtils.assertMemoryLeak(() -> {
            try (QwpEgressMockServer server = newServer(CAPABILITIES, QwpQueryClientVariablesTest::respond)) {
                server.setErrorSourceReporter(QwpQueryClientVariablesTest::errorSource);
                try (QuestDB db = QuestDB.connect("ws::addr=" + server.getAddress()
                        + ";sender_pool_min=0;query_pool_min=1;query_pool_max=1;failover=off;auth_timeout_ms=2000;");
                     Query q = db.borrowQuery()) {
                    QwpQueryOptions options = new QwpQueryOptions().errorPosition(true).variables(VARIABLES);
                    RecordingQueryHandler handler = new RecordingQueryHandler();
                    try {
                        q.sql(IN_VARIABLES).options(options).handler(handler).submit().await();
                        Assert.fail("the query must fail");
                    } catch (QueryException e) {
                        Assert.assertEquals(WebSocketResponse.STATUS_PARSE_ERROR, e.getStatus());
                        Assert.assertEquals("unexpected token [,]", e.getMessage());
                        Assert.assertEquals(7, e.getPosition());
                        Assert.assertEquals(QwpEgressMsgKind.ERROR_SOURCE_VARIABLES, e.getErrorSource());
                    }
                    handler.assertNoWrongOverloads();
                    Assert.assertEquals(QwpEgressMsgKind.ERROR_SOURCE_VARIABLES, handler.errorSource);

                    try {
                        q.sql(IN_SQL).options(options).submit().await();
                        Assert.fail("the query must fail");
                    } catch (QueryException e) {
                        Assert.assertEquals("Invalid column: nope", e.getMessage());
                        Assert.assertEquals(7, e.getPosition());
                        Assert.assertEquals(QwpEgressMsgKind.ERROR_SOURCE_SQL, e.getErrorSource());
                    }
                }
                server.assertNoFailure();
            }
        });
    }

    @Test
    public void testErrorSourceReachesTheHandler() throws Exception {
        // with and without the position, and with a handler that overrides only
        // the position-aware overload, which still sees the position
        TestUtils.assertMemoryLeak(() -> {
            try (QwpEgressMockServer server = newServer(CAPABILITIES, QwpQueryClientVariablesTest::respond);
                 QwpQueryClient client = newClient(server)) {
                server.setErrorSourceReporter(QwpQueryClientVariablesTest::errorSource);
                client.connect();
                for (boolean isPositionRequested : new boolean[]{true, false}) {
                    QwpQueryOptions options = new QwpQueryOptions().errorPosition(isPositionRequested).variables(VARIABLES);
                    final int expectedPosition = isPositionRequested ? 7 : QwpEgressMsgKind.NO_ERROR_POSITION;

                    RecordingQueryHandler handler = new RecordingQueryHandler();
                    client.execute(IN_VARIABLES, null, handler, options);
                    handler.assertOnlyError();
                    Assert.assertEquals(WebSocketResponse.STATUS_PARSE_ERROR, handler.errorStatus);
                    Assert.assertEquals(expectedPosition, handler.errorPosition);
                    Assert.assertEquals(QwpEgressMsgKind.ERROR_SOURCE_VARIABLES, handler.errorSource);

                    handler = new RecordingQueryHandler();
                    client.execute(IN_SQL, null, handler, options);
                    handler.assertOnlyError();
                    Assert.assertEquals(expectedPosition, handler.errorPosition);
                    Assert.assertEquals(QwpEgressMsgKind.ERROR_SOURCE_SQL, handler.errorSource);

                    PositionOnlyHandler positionOnly = new PositionOnlyHandler();
                    client.execute(IN_VARIABLES, null, positionOnly, options);
                    Assert.assertEquals(expectedPosition, positionOnly.position);
                }
                // a query that declares no variables asks for no source, and its
                // error reports the SQL text
                RecordingQueryHandler handler = new RecordingQueryHandler();
                client.execute(IN_SQL, null, handler, new QwpQueryOptions().errorPosition(true));
                handler.assertOnlyError();
                Assert.assertEquals(7, handler.errorPosition);
                Assert.assertEquals(QwpEgressMsgKind.ERROR_SOURCE_SQL, handler.errorSource);
                Assert.assertFalse(server.getRequests().get(server.getRequests().size() - 1).has(QwpEgressMsgKind.QUERY_FLAG_VARIABLES));
                server.assertNoFailure();
            }
        });
    }

    @Test
    public void testFailoverReplaysTheVariables() throws Exception {
        // the node that runs the query dies; the replay on the next node carries
        // the same variables
        TestUtils.assertMemoryLeak(() -> {
            try (QwpEgressMockServer dying = newServer(CAPABILITIES, r -> null);
                 QwpEgressMockServer healthy = newServer(CAPABILITIES, QwpQueryClientVariablesTest::respond)) {
                String config = "ws::addr=" + dying.getAddress() + ',' + healthy.getAddress()
                        + ";auth_timeout_ms=2000;failover_backoff_initial_ms=0;";
                try (QwpQueryClient client = QwpQueryClient.fromConfig(config)) {
                    client.connect();
                    RecordingQueryHandler handler = new RecordingQueryHandler();
                    client.execute(SELECT, null, handler, new QwpQueryOptions().variables(VARIABLES));
                    Assert.assertEquals(1, handler.failoverResetCount);
                    Assert.assertEquals(1, handler.execDoneCount);
                    handler.assertNoWrongOverloads();
                }
                Assert.assertEquals(VARIABLES, dying.getRequests().get(0).variables);
                Assert.assertEquals(1, healthy.getRequests().size());
                Assert.assertEquals(SELECT, healthy.getRequests().get(0).sql);
                Assert.assertEquals(VARIABLES, healthy.getRequests().get(0).variables);
                healthy.assertNoFailure();
            }
        });
    }

    @Test
    public void testOlderServerRefusesQueriesWithVariables() throws Exception {
        // A server that does not read the variables would run the query without
        // them: a version 1 connection, or one to a server without
        // CAP_QUERY_FLAGS. The query fails before it is sent, and the next query
        // without variables runs.
        final int[][] servers = {
                {QwpConstants.VERSION, CAPABILITIES},
                {QwpConstants.VERSION_3, QwpEgressMsgKind.CAP_QUERY_DETAILS},
        };
        for (int[] s : servers) {
            TestUtils.assertMemoryLeak(() -> {
                try (QwpEgressMockServer server = new QwpEgressMockServer(s[1], s[0], QwpQueryClientVariablesTest::respond);
                     QwpQueryClient client = newClient(server)) {
                    client.connect();
                    RecordingQueryHandler refused = new RecordingQueryHandler();
                    client.execute(SELECT, binds -> Assert.fail("binds of a refused query must not be encoded"), refused,
                            new QwpQueryOptions().variables(VARIABLES));
                    refused.assertOnlyError();
                    Assert.assertEquals(-1, refused.errorRequestId);
                    Assert.assertEquals(WebSocketResponse.STATUS_INTERNAL_ERROR, refused.errorStatus);
                    Assert.assertEquals("server cannot run the query with variables [qwpVersion=" + s[0]
                                    + ", capabilities=0x" + Integer.toHexString(s[1])
                                    + "]; they need a server that speaks QWP version 3 and advertises CAP_QUERY_FLAGS",
                            refused.errorMessage);
                    Assert.assertEquals(QwpEgressMsgKind.ERROR_SOURCE_SQL, refused.errorSource);
                    Assert.assertEquals("a refused query must not reach the server", 0, server.getRequests().size());

                    RecordingQueryHandler next = new RecordingQueryHandler();
                    client.execute(SELECT, null, next, new QwpQueryOptions().variables(""));
                    Assert.assertEquals(1, next.execDoneCount);
                    Assert.assertEquals(1, server.getRequests().size());
                    Assert.assertNull(server.getRequests().get(0).variables);
                    server.assertNoFailure();
                }
            });
        }
    }

    @Test
    public void testRequestCarriesTheVariablesLast() throws Exception {
        // after the timeout, the row window and the service account, as the
        // flag bits order them, and nothing after it
        TestUtils.assertMemoryLeak(() -> {
            try (QwpEgressMockServer server = newServer(CAPABILITIES, QwpQueryClientVariablesTest::respond);
                 QwpQueryClient client = newClient(server)) {
                client.connect();
                QwpQueryOptions options = new QwpQueryOptions()
                        .skipRows(5)
                        .maxRows(6)
                        .errorPosition(true)
                        .variables(VARIABLES);
                client.execute(SELECT, null, new RecordingQueryHandler(), options, 30_000);
                // each query carries the text the options hold when it starts
                options.variables("@lo := 11");
                client.execute(SELECT, null, new RecordingQueryHandler(), options);
                client.execute(SELECT, null, new RecordingQueryHandler(), options.variables(null));

                Assert.assertEquals(3, server.getRequests().size());
                QwpEgressFrames.QueryRequest r = server.getRequests().get(0);
                Assert.assertEquals(QwpEgressMsgKind.QUERY_FLAG_TIMEOUT
                        | QwpEgressMsgKind.QUERY_FLAG_SKIP_ROWS
                        | QwpEgressMsgKind.QUERY_FLAG_MAX_ROWS
                        | QwpEgressMsgKind.QUERY_FLAG_ERROR_POSITION
                        | QwpEgressMsgKind.QUERY_FLAG_SERVICE_ACCOUNT
                        | QwpEgressMsgKind.QUERY_FLAG_VARIABLES, r.queryFlags);
                Assert.assertEquals(SELECT, r.sql);
                Assert.assertEquals(30_000, r.timeoutMs);
                Assert.assertEquals(5, r.skipRows);
                Assert.assertEquals(6, r.maxRows);
                Assert.assertEquals("", r.serviceAccount);
                Assert.assertEquals(VARIABLES, r.variables);
                Assert.assertEquals(r.toString(), 0, r.trailingBytes);

                r = server.getRequests().get(1);
                Assert.assertEquals("@lo := 11", r.variables);
                Assert.assertEquals(r.toString(), 0, r.trailingBytes);

                r = server.getRequests().get(2);
                Assert.assertFalse(r.has(QwpEgressMsgKind.QUERY_FLAG_VARIABLES));
                Assert.assertNull(r.variables);
                Assert.assertEquals(r.toString(), 0, r.trailingBytes);
                server.assertNoFailure();
            }
        });
    }

    /**
     * Where the mock server says the error of a request lies, see
     * {@link #respond}.
     */
    private static Byte errorSource(QwpEgressFrames.QueryRequest r) {
        return r.sql.equals(IN_VARIABLES) ? QwpEgressMsgKind.ERROR_SOURCE_VARIABLES : QwpEgressMsgKind.ERROR_SOURCE_SQL;
    }

    private static QwpQueryClient newClient(QwpEgressMockServer server) {
        return QwpQueryClient.fromConfig("ws::addr=" + server.getAddress() + ";auth_timeout_ms=2000;failover=off;");
    }

    /**
     * A mock server that advertises {@code capabilities} and negotiates QWP
     * version 3, as the server does with this client.
     */
    private static QwpEgressMockServer newServer(int capabilities, QwpEgressMockServer.Responder responder)
            throws IOException, InterruptedException {
        return new QwpEgressMockServer(capabilities, QwpConstants.VERSION_3, responder);
    }

    /**
     * Fails {@link #IN_VARIABLES} and {@link #IN_SQL} at position 7 when the
     * request asks for the position, as the server reports an error in the
     * variables at its offset in them; runs any other query as a statement.
     */
    private static byte[][] respond(QwpEgressFrames.QueryRequest r) {
        if (r.sql.equals(IN_VARIABLES) || r.sql.equals(IN_SQL)) {
            String message = r.sql.equals(IN_VARIABLES) ? "unexpected token [,]" : "Invalid column: nope";
            QwpEgressFrames.Body error = QwpEgressFrames.queryError(r.requestId, WebSocketResponse.STATUS_PARSE_ERROR, message);
            if (r.has(QwpEgressMsgKind.QUERY_FLAG_ERROR_POSITION)) {
                error.i32(7);
            }
            return new byte[][]{error.toFrame()};
        }
        return new byte[][]{QwpEgressFrames.execDone(r.requestId, 2, 0).toFrame()};
    }

    /**
     * A handler written before the error source existed: it overrides the
     * position-aware overload alone.
     */
    private static final class PositionOnlyHandler implements QwpColumnBatchHandler {
        int position = Integer.MIN_VALUE;

        @Override
        public void onBatch(QwpColumnBatch batch) {
        }

        @Override
        public void onEnd(long totalRows) {
        }

        @Override
        public void onError(byte status, String message) {
            Assert.fail("the position-aware overload must receive the error");
        }

        @Override
        public void onError(long requestId, byte status, String message, int position) {
            this.position = position;
        }
    }
}
