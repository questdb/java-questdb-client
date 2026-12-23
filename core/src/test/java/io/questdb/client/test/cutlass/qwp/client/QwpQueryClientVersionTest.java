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

import io.questdb.client.cutlass.http.client.HttpClientException;
import io.questdb.client.cutlass.qwp.client.QwpEgressMsgKind;
import io.questdb.client.cutlass.qwp.client.QwpQueryClient;
import io.questdb.client.cutlass.qwp.client.QwpQueryOptions;
import io.questdb.client.cutlass.qwp.client.QwpVersionMismatchException;
import io.questdb.client.cutlass.qwp.protocol.QwpConstants;
import io.questdb.client.test.tools.TestUtils;
import org.junit.Assert;
import org.junit.Test;

import java.util.Arrays;
import java.util.concurrent.TimeUnit;

/**
 * The QWP version the query client negotiates at the upgrade. It asks for
 * version 3 and speaks versions 1 and 3, so it fails to connect to a server
 * that names any other version. Version 2 is the one QuestDB 9.4.0 to 9.4.2
 * name for a client that asks for more: their frames have an earlier layout,
 * which the client would misread. A failover replay goes by the version of the
 * connection it runs on, not of the one the query started on. The server's
 * side of the negotiation, and the INTERVAL, NULL and LONG128 columns of
 * version 3, are checked against a live server in the questdb repo
 * (QwpEgressVersionWireTest, QwpEgressTypesExhaustiveTest).
 */
public class QwpQueryClientVersionTest {
    private static final String SQL = "SELECT x FROM t";

    @Test
    public void testAsksForVersion3() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            try (QwpEgressMockServer server = new QwpEgressMockServer(0, QwpQueryClientVersionTest::threeRows);
                 QwpQueryClient client = newClient(server)) {
                client.connect();
                Assert.assertEquals("3", server.pollMaxVersionRequest(5, TimeUnit.SECONDS));
            }
        });
    }

    @Test
    public void testFailoverReplaysAtTheVersionOfTheNewServer() throws Exception {
        // A cluster upgraded node by node: the upgraded node dies mid-query, and the
        // replay lands on one that still speaks version 1. That node advertises the
        // capabilities but ignores the flags that came with version 3, so the replay
        // leaves out the options it can do without, and is refused before it is sent
        // when it needs the service account or the variables.
        final int capabilities = QwpEgressMsgKind.CAP_QUERY_FLAGS | QwpEgressMsgKind.CAP_QUERY_DETAILS;
        final long optionFlags = QwpEgressMsgKind.QUERY_FLAG_DESIGNATED_TIMESTAMP | QwpEgressMsgKind.QUERY_FLAG_OMIT_BINARY_VALUES;
        // {service account, variables, error of the replay or null when it runs}
        final String[][] cases = {
                {null, null, null},
                {"sa", null, "server cannot run the query as service account sa [qwpVersion=1, capabilities=0x12];"
                        + " it needs a server that speaks QWP version 3 and advertises CAP_QUERY_FLAGS"},
                {null, "@lo := 10", "server cannot run the query with variables [qwpVersion=1, capabilities=0x12];"
                        + " they need a server that speaks QWP version 3 and advertises CAP_QUERY_FLAGS"},
        };
        for (String[] c : cases) {
            TestUtils.assertMemoryLeak(() -> {
                try (QwpEgressMockServer upgraded = new QwpEgressMockServer(capabilities, QwpConstants.VERSION_3, r -> null);
                     QwpEgressMockServer old = new QwpEgressMockServer(capabilities, QwpConstants.VERSION, QwpQueryClientVersionTest::threeRows);
                     QwpQueryClient client = QwpQueryClient.fromConfig("ws::addr=" + upgraded.getAddress() + ',' + old.getAddress()
                             + ";auth_timeout_ms=2000;failover_backoff_initial_ms=0;")) {
                    client.setServiceAccount(c[0]);
                    client.connect();
                    Assert.assertEquals(3, client.getNegotiatedQwpVersion());
                    RecordingQueryHandler handler = new RecordingQueryHandler();
                    client.execute(SQL, handler, new QwpQueryOptions()
                            .designatedTimestamp(true)
                            .omitBinaryValues(true)
                            .variables(c[1]));

                    // the first attempt asked the upgraded node for everything
                    Assert.assertEquals(1, upgraded.getRequests().size());
                    QwpEgressFrames.QueryRequest first = upgraded.getRequests().get(0);
                    Assert.assertEquals(optionFlags, first.queryFlags & optionFlags);
                    Assert.assertEquals(c[0] == null ? "" : c[0], first.serviceAccount);
                    Assert.assertEquals(c[1], first.variables);

                    Assert.assertEquals(1, handler.failoverResetCount);
                    Assert.assertEquals(1, client.getNegotiatedQwpVersion());
                    if (c[2] == null) {
                        Assert.assertEquals(0, handler.errorCount);
                        Assert.assertEquals(Arrays.asList(1L, 2L, 3L), handler.values);
                        handler.assertNoDetails();
                        Assert.assertEquals(1, old.getRequests().size());
                        QwpEgressFrames.QueryRequest replay = old.getRequests().get(0);
                        Assert.assertFalse(replay.toString(), replay.hasQueryFlags);
                    } else {
                        handler.assertOnlyError();
                        Assert.assertEquals(c[2], handler.errorMessage);
                        Assert.assertEquals("a refused replay must not reach the server", 0, old.getRequests().size());
                    }
                    upgraded.assertNoFailure();
                    old.assertNoFailure();
                }
            });
        }
    }

    @Test
    public void testRejectsVersion2OfQuestDb940To942() throws Exception {
        assertConnectFails(
                2,
                "WebSocket upgrade failed: server advertised unsupported QWP version 2 [client max=3];"
                        + " QuestDB 9.4.0 to 9.4.2 and QuestDB Enterprise 3.3.0 to 3.3.1 speak this earlier"
                        + " version of the query protocol, upgrade the server"
        );
    }

    @Test
    public void testRejectsVersionsOutsideItsRange() throws Exception {
        assertConnectFails(4, "WebSocket upgrade failed: server advertised unsupported QWP version 4 [client max=3]");
        assertConnectFails(99, "WebSocket upgrade failed: server advertised unsupported QWP version 99 [client max=3]");
    }

    @Test
    public void testRunsQueriesAtTheVersionTheServerNames() throws Exception {
        // 0 sends no X-QWP-Version, which the client reads as version 1
        int[][] advertisedAndNegotiated = {{0, 1}, {1, 1}, {3, 3}};
        for (int[] versions : advertisedAndNegotiated) {
            TestUtils.assertMemoryLeak(() -> {
                try (QwpEgressMockServer server = new QwpEgressMockServer(0, QwpQueryClientVersionTest::threeRows);
                     QwpQueryClient client = newClient(server)) {
                    server.setAdvertisedQwpVersion(versions[0]);
                    client.connect();
                    Assert.assertEquals(versions[1], client.getNegotiatedQwpVersion());
                    // the mock stamps the version on every frame, and the decoder
                    // takes a RESULT_BATCH of the negotiated version only
                    RecordingQueryHandler handler = new RecordingQueryHandler();
                    client.execute(SQL, handler);
                    handler.assertNoWrongOverloads();
                    Assert.assertEquals("advertised version " + versions[0], 0, handler.errorCount);
                    Assert.assertEquals(1, handler.endCount);
                    Assert.assertEquals(Arrays.asList(1L, 2L, 3L), handler.values);
                    server.assertNoFailure();
                }
            });
        }
    }

    /**
     * Asserts that the client fails to connect to a server that names
     * {@code advertisedVersion} in its upgrade response, with
     * {@code expectedError}, and sends no query.
     */
    private static void assertConnectFails(int advertisedVersion, String expectedError) throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            try (QwpEgressMockServer server = new QwpEgressMockServer(0, QwpQueryClientVersionTest::threeRows);
                 QwpQueryClient client = newClient(server)) {
                server.setAdvertisedQwpVersion(advertisedVersion);
                try {
                    client.connect();
                    Assert.fail("the client must not connect to a server that names version " + advertisedVersion);
                } catch (HttpClientException e) {
                    Assert.assertEquals("all QWP endpoints unreachable [count=1, lastError=" + expectedError + ']', e.getMessage());
                    Assert.assertTrue("cause: " + e.getCause(), e.getCause() instanceof QwpVersionMismatchException);
                    Assert.assertEquals(expectedError, e.getCause().getMessage());
                }
                Assert.assertEquals("3", server.pollMaxVersionRequest(5, TimeUnit.SECONDS));
                Assert.assertTrue(server.getRequests().isEmpty());
                server.assertNoFailure();
            }
        });
    }

    private static QwpQueryClient newClient(QwpEgressMockServer server) {
        return QwpQueryClient.fromConfig("ws::addr=" + server.getAddress() + ";auth_timeout_ms=2000;");
    }

    /**
     * Answers every query with one LONG column of the values 1, 2 and 3.
     */
    private static byte[][] threeRows(QwpEgressFrames.QueryRequest r) {
        return new byte[][]{
                QwpEgressFrames.resultBatchOfLongs(r.requestId, 0, 1, 2, 3),
                QwpEgressFrames.resultEnd(r.requestId, 0, 3).toFrame()
        };
    }
}
