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

package io.questdb.client.test.cutlass.http.client;

import io.questdb.client.test.cutlass.http.client.WebSocketClientSchemaNegotiationTest.ScriptedSocket;
import io.questdb.client.test.cutlass.http.client.WebSocketClientSchemaNegotiationTest.TestClient;
import io.questdb.client.test.tools.TestUtils;
import org.junit.Assert;
import org.junit.Test;

public class WebSocketClientTransactionNegotiationTest {

    @Test
    public void testMaxUncommittedRowsAbsentMalformedNegativeAndLargeValues() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            ScriptedSocket socket = new ScriptedSocket(
                    "X-QWP-Version: 1\r\nX-QWP-Max-Batch-Size: 16777216\r\n",
                    "X-QWP-Max-Uncommitted-Rows: lots\r\n",
                    "X-QWP-Max-Uncommitted-Rows: -5\r\n",
                    "x-qwp-max-uncommitted-rows:  5000000000 \r\n",
                    ""
            );
            try (TestClient client = new TestClient(socket)) {
                client.connect("localhost", 9000);
                client.upgrade("/write/v4", 1000, null);
                Assert.assertEquals(0L, client.getServerMaxUncommittedRows());

                client.disconnect();
                socket.nextResponse();
                client.connect("localhost", 9000);
                client.upgrade("/write/v4", 1000, null);
                Assert.assertEquals(0L, client.getServerMaxUncommittedRows());

                client.disconnect();
                socket.nextResponse();
                client.connect("localhost", 9000);
                client.upgrade("/write/v4", 1000, null);
                Assert.assertEquals(0L, client.getServerMaxUncommittedRows());

                client.disconnect();
                socket.nextResponse();
                client.connect("localhost", 9000);
                client.upgrade("/write/v4", 1000, null);
                Assert.assertEquals(5_000_000_000L, client.getServerMaxUncommittedRows());

                client.disconnect();
                Assert.assertEquals("disconnect must clear per-connection limit",
                        0L, client.getServerMaxUncommittedRows());
                socket.nextResponse();
                client.connect("localhost", 9000);
                client.upgrade("/write/v4", 1000, null);
                Assert.assertEquals(0L, client.getServerMaxUncommittedRows());
            }
        });
    }

    @Test
    public void testRollbackHeaderNegotiationRequiresRequestAndIgnoresNonEnabledOrSpoofedHeaders() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            // Default: client does not request rollback and ignores unsolicited X-QWP-Rollback.
            ScriptedSocket unsolicited = new ScriptedSocket("X-QWP-Rollback: enabled\r\n");
            try (TestClient client = new TestClient(unsolicited)) {
                client.connect("localhost", 9000);
                client.upgrade("/write/v4", 1000, null);
                Assert.assertFalse(unsolicited.request().contains("X-QWP-Request-Rollback:"));
                Assert.assertFalse(client.isServerRollbackEnabled());
            }

            // Requested: case-insensitive "enabled" confirms; non-"enabled", empty, spoofed, and absent do not.
            ScriptedSocket requested = new ScriptedSocket(
                    "X-QWP-Rollback: EnAbLeD\r\n",
                    "X-QWP-Rollback: disabled\r\n",
                    "X-QWP-Rollback: \r\n",
                    "Not-X-QWP-Rollback: enabled\r\nNot-X-QWP-Max-Uncommitted-Rows: 123\r\n",
                    "X-Comment: X-QWP-Rollback: enabled\r\nX-Other: X-QWP-Max-Uncommitted-Rows: 456\r\n"
            );
            try (TestClient client = new TestClient(requested)) {
                client.setQwpRequestRollback(true);

                client.connect("localhost", 9000);
                client.upgrade("/write/v4", 1000, null);
                Assert.assertTrue(requested.request().contains("X-QWP-Request-Rollback: true\r\n"));
                Assert.assertTrue(client.isServerRollbackEnabled());

                client.disconnect();
                Assert.assertFalse("disconnect must clear per-connection rollback confirmation",
                        client.isServerRollbackEnabled());

                for (int i = 1; i < 5; i++) {
                    requested.nextResponse();
                    client.connect("localhost", 9000);
                    client.upgrade("/write/v4", 1000, null);
                    Assert.assertFalse("response " + i + " must not confirm rollback", client.isServerRollbackEnabled());
                    Assert.assertEquals("response " + i + " must not spoof uncommitted row limit",
                            0L, client.getServerMaxUncommittedRows());
                    client.disconnect();
                }
            }
        });
    }
}
