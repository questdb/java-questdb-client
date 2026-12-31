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
import io.questdb.client.QuestDB;
import io.questdb.client.cutlass.qwp.client.QwpColumnBatch;
import io.questdb.client.cutlass.qwp.client.QwpEgressMsgKind;
import io.questdb.client.cutlass.qwp.client.QwpQueryClient;
import io.questdb.client.cutlass.qwp.client.QwpQueryDetails;
import io.questdb.client.cutlass.qwp.client.QwpServerInfo;
import io.questdb.client.cutlass.qwp.client.WebSocketResponse;
import io.questdb.client.cutlass.qwp.protocol.QwpConstants;
import io.questdb.client.test.tools.TestUtils;
import org.junit.Assert;
import org.junit.Test;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;

/**
 * The service account the client's queries run as,
 * {@link QwpEgressMsgKind#QUERY_FLAG_SERVICE_ACCOUNT}: every query on a
 * version 3 connection names it, the account the server reports with the
 * query's last frame replaces it, before the handler hears how the query
 * ended, and it holds across failover reconnects. An account set while a query
 * runs is for the next query. A connection whose server does not read it never
 * runs a query while the client runs as a service account. The mock server
 * reports what each test tells it to, as the server reports what
 * {@code ASSUME SERVICE ACCOUNT}, {@code EXIT SERVICE ACCOUNT} and a revoked
 * grant leave the connection running as. The questdb repo checks the same
 * against a live server.
 */
public class QwpQueryClientServiceAccountTest {
    private static final String ASSUME = "ASSUME SERVICE ACCOUNT sa";
    private static final String ASSUME_OTHER = "ASSUME SERVICE ACCOUNT other";
    private static final int CAPABILITIES = QwpEgressMsgKind.CAP_QUERY_FLAGS | QwpEgressMsgKind.CAP_QUERY_DETAILS;
    private static final String EXIT = "EXIT SERVICE ACCOUNT sa";
    // fails with the error the server reports when the user may no longer assume the account
    private static final String REVOKED = "SELECT 'revoked'";
    private static final String SELECT = "SELECT 1";

    @Test
    public void testBaselineErrorLeavesTheAccount() throws Exception {
        // the server answers a request whose flags it could not read with a
        // QUERY_ERROR that ends with its message: the request changed nothing
        TestUtils.assertMemoryLeak(() -> {
            try (QwpEgressMockServer server = newServer(CAPABILITIES, r -> {
                if (r.sql.equals(SELECT)) {
                    return new byte[][]{QwpEgressFrames.execDone(r.requestId, 2, 0).serviceAccount(r.serviceAccount).toFrame()};
                }
                return new byte[][]{QwpEgressFrames.queryError(r.requestId, WebSocketResponse.STATUS_PARSE_ERROR,
                        "incomplete varint: buffer underflow").toFrame()};
            });
                 QwpQueryClient client = newClient(server)) {
                server.setServiceAccountReporter(null);
                client.setServiceAccount("sa");
                client.connect();
                AccountRecorder failed = new AccountRecorder(client);
                client.execute("SELECT broken", failed);
                failed.assertOnlyError();
                Assert.assertEquals("incomplete varint: buffer underflow", failed.errorMessage);
                Assert.assertEquals(Arrays.asList("sa"), failed.accounts);
                Assert.assertEquals("sa", client.getServiceAccount());

                client.execute(SELECT, new AccountRecorder(client));
                Assert.assertEquals("sa", server.getRequests().get(1).serviceAccount);
                server.assertNoFailure();
            }
        });
    }

    @Test
    public void testFailoverReplaysWithTheAccount() throws Exception {
        // the node that ran ASSUME dies mid-query; the replay on the next node
        // names the account, which that node never saw assumed
        TestUtils.assertMemoryLeak(() -> {
            try (QwpEgressMockServer dying = newServer(CAPABILITIES, r -> r.sql.equals(ASSUME) ? execDone(r) : null);
                 QwpEgressMockServer healthy = newServer(CAPABILITIES, QwpQueryClientServiceAccountTest::execDone)) {
                dying.setServiceAccountReporter(QwpQueryClientServiceAccountTest::assumeAndExit);
                String config = "ws::addr=" + dying.getAddress() + ',' + healthy.getAddress()
                        + ";auth_timeout_ms=2000;failover_backoff_initial_ms=0;";
                try (QwpQueryClient client = QwpQueryClient.fromConfig(config)) {
                    client.connect();
                    client.execute(ASSUME, new AccountRecorder(client));
                    Assert.assertEquals("sa", client.getServiceAccount());

                    AccountRecorder replayed = new AccountRecorder(client);
                    client.execute(SELECT, replayed);
                    Assert.assertEquals(1, replayed.failoverResetCount);
                    Assert.assertEquals(1, replayed.execDoneCount);
                    Assert.assertEquals("sa", client.getServiceAccount());
                }
                Assert.assertEquals("sa", dying.getRequests().get(1).serviceAccount);
                Assert.assertEquals(1, healthy.getRequests().size());
                Assert.assertEquals(SELECT, healthy.getRequests().get(0).sql);
                Assert.assertEquals("sa", healthy.getRequests().get(0).serviceAccount);
                dying.assertNoFailure();
                healthy.assertNoFailure();
            }
        });
    }

    @Test
    public void testFailoverReplaysWithTheAccountTheQueryStartedWith() throws Exception {
        // an account set between the attempts is for the next query, not for the
        // replay of this one
        TestUtils.assertMemoryLeak(() -> {
            try (QwpEgressMockServer dying = newServer(CAPABILITIES, r -> null);
                 QwpEgressMockServer healthy = newServer(CAPABILITIES, QwpQueryClientServiceAccountTest::execDone)) {
                String config = "ws::addr=" + dying.getAddress() + ',' + healthy.getAddress()
                        + ";auth_timeout_ms=2000;failover_backoff_initial_ms=0;";
                try (QwpQueryClient client = QwpQueryClient.fromConfig(config)) {
                    client.setServiceAccount("sa");
                    client.connect();
                    AccountRecorder replayed = new AccountRecorder(client) {
                        @Override
                        public void onFailoverReset(long requestId, QwpServerInfo newNode) {
                            super.onFailoverReset(requestId, newNode);
                            client.setServiceAccount("other");
                        }
                    };
                    client.execute(SELECT, replayed);
                    Assert.assertEquals(1, replayed.failoverResetCount);
                    Assert.assertEquals(1, replayed.execDoneCount);
                    Assert.assertEquals("other", client.getServiceAccount());
                    client.execute(SELECT, new AccountRecorder(client));
                }
                Assert.assertEquals("sa", dying.getRequests().get(0).serviceAccount);
                Assert.assertEquals(Arrays.asList("sa", "other"), namedAccounts(healthy));
                dying.assertNoFailure();
                healthy.assertNoFailure();
            }
        });
    }

    @Test
    public void testOlderServerRefusesQueriesAsServiceAccount() throws Exception {
        // A server that does not read the service account would run the query
        // as the user: a version 1 connection, or one to a server without
        // CAP_QUERY_FLAGS. The query fails before it is sent, the client keeps
        // its account, and queries run again once the client runs as the user.
        final int[][] servers = {
                {QwpConstants.VERSION, CAPABILITIES},
                {QwpConstants.VERSION_3, QwpEgressMsgKind.CAP_QUERY_DETAILS},
        };
        for (int[] s : servers) {
            TestUtils.assertMemoryLeak(() -> {
                try (QwpEgressMockServer server = new QwpEgressMockServer(s[1], s[0], QwpQueryClientServiceAccountTest::execDone);
                     QwpQueryClient client = newClient(server)) {
                    client.connect();
                    client.execute(SELECT, new AccountRecorder(client));
                    Assert.assertEquals(1, server.getRequests().size());
                    Assert.assertNull(server.getRequests().get(0).serviceAccount);

                    client.setServiceAccount("sa");
                    AccountRecorder refused = new AccountRecorder(client);
                    client.execute(SELECT, binds -> Assert.fail("binds of a refused query must not be encoded"), refused);
                    refused.assertOnlyError();
                    Assert.assertEquals(-1, refused.errorRequestId);
                    Assert.assertEquals(WebSocketResponse.STATUS_INTERNAL_ERROR, refused.errorStatus);
                    Assert.assertEquals("server cannot run the query as service account sa [qwpVersion=" + s[0]
                                    + ", capabilities=0x" + Integer.toHexString(s[1])
                                    + "]; it needs a server that speaks QWP version 3 and advertises CAP_QUERY_FLAGS",
                            refused.errorMessage);
                    Assert.assertEquals("a refused query must not reach the server", 1, server.getRequests().size());
                    Assert.assertEquals("sa", client.getServiceAccount());

                    client.setServiceAccount(null);
                    AccountRecorder next = new AccountRecorder(client);
                    client.execute(SELECT, next);
                    Assert.assertEquals(1, next.execDoneCount);
                    Assert.assertEquals(2, server.getRequests().size());
                    Assert.assertNull(server.getRequests().get(1).serviceAccount);
                    server.assertNoFailure();
                }
            });
        }
    }

    @Test
    public void testPooledHandleStartsAsTheUser() throws Exception {
        // a service account a borrower assumes lasts until it returns the
        // handle: the next borrower of the same pooled client runs as the user
        TestUtils.assertMemoryLeak(() -> {
            try (QwpEgressMockServer server = newServer(CAPABILITIES, QwpQueryClientServiceAccountTest::execDone)) {
                server.setServiceAccountReporter(QwpQueryClientServiceAccountTest::assumeAndExit);
                try (QuestDB db = QuestDB.connect("ws::addr=" + server.getAddress()
                        + ";sender_pool_min=0;query_pool_min=1;query_pool_max=1;failover=off;auth_timeout_ms=2000;")) {
                    try (Query q = db.borrowQuery()) {
                        RecordingQueryHandler handler = new RecordingQueryHandler();
                        q.sql(ASSUME).handler(handler).submit().await();
                        q.sql(SELECT).submit().await();
                        handler.assertNoWrongOverloads();
                        Assert.assertEquals(2, handler.execDoneCount);
                    }
                    try (Query q = db.borrowQuery()) {
                        RecordingQueryHandler handler = new RecordingQueryHandler();
                        q.sql(SELECT).handler(handler).submit().await();
                        handler.assertNoWrongOverloads();
                        Assert.assertEquals(1, handler.execDoneCount);
                    }
                }
                Assert.assertEquals(Arrays.asList("", "sa", ""), namedAccounts(server));
                server.assertNoFailure();
            }
        });
    }

    @Test
    public void testReportedAccountReplacesTheClients() throws Exception {
        // ASSUME and EXIT change the account, ASSUME also from one account to
        // another, and so does the server when the user can no longer assume it:
        // each query names the account the one before it left, and the handler
        // sees the account the next one runs as
        TestUtils.assertMemoryLeak(() -> {
            try (QwpEgressMockServer server = newServer(CAPABILITIES, r -> r.sql.equals(REVOKED)
                    ? new byte[][]{QwpEgressFrames.queryError(r.requestId, WebSocketResponse.STATUS_SECURITY_ERROR,
                    "Access denied to SERVICE ACCOUNT sa, switched back to admin").toFrame()}
                    : execDone(r));
                 QwpQueryClient client = newClient(server)) {
                server.setServiceAccountReporter(QwpQueryClientServiceAccountTest::assumeAndExit);
                client.connect();
                Assert.assertNull(client.getServiceAccount());
                AccountRecorder handler = new AccountRecorder(client);
                for (String sql : new String[]{SELECT, ASSUME_OTHER, SELECT, ASSUME, SELECT, EXIT, SELECT, ASSUME, REVOKED, SELECT}) {
                    client.execute(sql, handler);
                }
                Assert.assertEquals(9, handler.execDoneCount);
                Assert.assertEquals(1, handler.errorCount);
                Assert.assertEquals(WebSocketResponse.STATUS_SECURITY_ERROR, handler.errorStatus);
                Assert.assertEquals(Arrays.asList(null, "other", "other", "sa", "sa", null, null, "sa", null, null), handler.accounts);
                Assert.assertNull(client.getServiceAccount());

                List<String> named = new ArrayList<>();
                for (QwpEgressFrames.QueryRequest r : server.getRequests()) {
                    Assert.assertEquals(r.toString(), QwpEgressMsgKind.QUERY_FLAG_SERVICE_ACCOUNT, r.queryFlags);
                    Assert.assertEquals(r.toString(), 0, r.trailingBytes);
                    named.add(r.serviceAccount);
                }
                Assert.assertEquals(Arrays.asList("", "", "other", "other", "sa", "sa", "", "", "sa", ""), named);
                server.assertNoFailure();
            }
        });
    }

    @Test
    public void testSetServiceAccount() throws Exception {
        // as ASSUME and EXIT without SQL: the next query names the account, and
        // the server's report replaces it
        TestUtils.assertMemoryLeak(() -> {
            try (QwpEgressMockServer server = newServer(CAPABILITIES, r -> "nope".equals(r.serviceAccount) ? refuse(r) : execDone(r));
                 QwpQueryClient client = newClient(server)) {
                // before the client connects, and a name the server looks up verbatim
                client.setServiceAccount("s\u00e9rvice \u20ac\uD834\uDD1E");
                Assert.assertEquals("s\u00e9rvice \u20ac\uD834\uDD1E", client.getServiceAccount());
                client.connect();
                client.execute(SELECT, new AccountRecorder(client));
                client.setServiceAccount("");
                Assert.assertNull(client.getServiceAccount());
                client.execute(SELECT, new AccountRecorder(client));
                client.setServiceAccount("sa");
                client.setServiceAccount(null);
                Assert.assertNull(client.getServiceAccount());
                client.execute(SELECT, new AccountRecorder(client));

                // the server refuses the account: the query fails, and reports the user
                server.setServiceAccountReporter(r -> "");
                client.setServiceAccount("nope");
                AccountRecorder refused = new AccountRecorder(client);
                client.execute(SELECT, refused);
                refused.assertOnlyError();
                Assert.assertEquals(WebSocketResponse.STATUS_SECURITY_ERROR, refused.errorStatus);
                Assert.assertEquals("[-1] User cannot assume service account [user=admin, service account=nope]", refused.errorMessage);
                Assert.assertEquals(Arrays.asList((String) null), refused.accounts);
                Assert.assertNull(client.getServiceAccount());

                Assert.assertEquals(Arrays.asList("s\u00e9rvice \u20ac\uD834\uDD1E", "", "", "nope"), namedAccounts(server));
                server.assertNoFailure();
            }
        });
    }

    @Test
    public void testSetServiceAccountFromOnBatch() throws Exception {
        // the running query keeps the account it named, and its report does not
        // undo the one set for the next query, in either direction
        TestUtils.assertMemoryLeak(() -> {
            try (QwpEgressMockServer server = newServer(CAPABILITIES, r -> new byte[][]{
                    QwpEgressFrames.resultBatchOfLongs(r.requestId, 0, 1),
                    QwpEgressFrames.resultEnd(r.requestId, 0, 1).toFrame()
            });
                 QwpQueryClient client = newClient(server)) {
                client.connect();
                for (String next : new String[]{"sa", "other", null}) {
                    AccountRecorder handler = new AccountRecorder(client) {
                        @Override
                        public void onBatch(QwpColumnBatch batch) {
                            super.onBatch(batch);
                            client.setServiceAccount(next);
                        }
                    };
                    client.execute(SELECT, handler);
                    Assert.assertEquals(1, handler.endCount);
                    Assert.assertEquals(Arrays.asList(next), handler.accounts);
                    Assert.assertEquals(next, client.getServiceAccount());
                }
                client.execute(SELECT, new AccountRecorder(client));
                Assert.assertEquals(Arrays.asList("", "sa", "other", ""), namedAccounts(server));
                server.assertNoFailure();
            }
        });
    }

    @Test
    public void testSetServiceAccountWhileTheQueryChangesTheAccount() throws Exception {
        // another thread sets the account while the client waits for a query that
        // itself changes it, ASSUME, EXIT or one that finds the grant revoked: the
        // reported account replaces the one the query named, not the one set since,
        // even when that is the same one again, set through the same String.
        // The mock server builds the report before it sends the query's last frame,
        // so the account is always set while the query runs.
        TestUtils.assertMemoryLeak(() -> {
            for (String sql : new String[]{ASSUME, EXIT, REVOKED}) {
                final String runAs = sql.equals(ASSUME) ? null : "sa";
                for (String next : new String[]{"other", runAs}) {
                    final String message = sql + ", set to " + next;
                    try (QwpEgressMockServer server = newServer(CAPABILITIES, r -> r.sql.equals(REVOKED) ? refuse(r) : execDone(r));
                         QwpQueryClient client = newClient(server)) {
                        client.setServiceAccount(runAs);
                        client.connect();
                        server.setServiceAccountReporter(r -> {
                            client.setServiceAccount(next);
                            return assumeAndExit(r);
                        });
                        AccountRecorder handler = new AccountRecorder(client);
                        client.execute(sql, handler);
                        Assert.assertEquals(message, Collections.singletonList(next), handler.accounts);
                        Assert.assertEquals(message, next, client.getServiceAccount());

                        server.setServiceAccountReporter(r -> r.serviceAccount);
                        client.execute(SELECT, new AccountRecorder(client));
                        Assert.assertEquals(message, Arrays.asList(runAs == null ? "" : runAs, next == null ? "" : next), namedAccounts(server));
                        server.assertNoFailure();
                    }
                }
            }
        });
    }

    /**
     * What the queries of these tests leave the connection running as: ASSUME
     * assumes {@code sa}, EXIT and the revoked query leave it, and any other
     * query keeps the account it names.
     */
    private static String assumeAndExit(QwpEgressFrames.QueryRequest r) {
        switch (r.sql) {
            case ASSUME:
                return "sa";
            case ASSUME_OTHER:
                return "other";
            case EXIT:
            case REVOKED:
                return "";
            default:
                return r.serviceAccount;
        }
    }

    private static byte[][] execDone(QwpEgressFrames.QueryRequest r) {
        return new byte[][]{QwpEgressFrames.execDone(r.requestId, 2, 0).toFrame()};
    }

    /**
     * The service account each request the server received names, "" for the user.
     */
    private static List<String> namedAccounts(QwpEgressMockServer server) {
        List<String> named = new ArrayList<>();
        for (QwpEgressFrames.QueryRequest r : server.getRequests()) {
            named.add(r.serviceAccount);
        }
        return named;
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
     * Fails {@code r} as the server does when the user may not assume the service
     * account it names.
     */
    private static byte[][] refuse(QwpEgressFrames.QueryRequest r) {
        return new byte[][]{QwpEgressFrames.queryError(r.requestId, WebSocketResponse.STATUS_SECURITY_ERROR,
                "[-1] User cannot assume service account [user=admin, service account=" + r.serviceAccount + ']').toFrame()};
    }

    /**
     * Records the account the client runs as when each query ends, as its
     * handler sees it.
     */
    private static class AccountRecorder extends RecordingQueryHandler {
        final List<String> accounts = new ArrayList<>();
        private final QwpQueryClient client;

        AccountRecorder(QwpQueryClient client) {
            this.client = client;
        }

        @Override
        public void onEnd(long requestId, long totalRows, QwpQueryDetails details) {
            accounts.add(client.getServiceAccount());
            super.onEnd(requestId, totalRows, details);
        }

        @Override
        public void onError(long requestId, byte status, String message, int position, byte errorSource) {
            accounts.add(client.getServiceAccount());
            super.onError(requestId, status, message, position, errorSource);
        }

        @Override
        public void onExecDone(long requestId, short opType, long rowsAffected, QwpQueryDetails details) {
            accounts.add(client.getServiceAccount());
            super.onExecDone(requestId, opType, rowsAffected, details);
        }
    }
}
