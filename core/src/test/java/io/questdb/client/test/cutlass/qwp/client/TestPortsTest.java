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

import org.junit.Assert;
import org.junit.Test;

import java.net.ConnectException;
import java.net.InetSocketAddress;
import java.net.Socket;

public class TestPortsTest {

    @Test
    public void testClosedPortRefusesConnectionsAndClosesIdempotently() throws Exception {
        TestPorts.ClosedPort closed = new TestPorts.ClosedPort();
        try {
            int port = closed.port();
            Assert.assertTrue("port must be in [1, 65535], got " + port, port > 0 && port <= 65_535);
            Assert.assertEquals("127.0.0.1:" + port, closed.address());

            try (Socket probe = new Socket()) {
                probe.connect(new InetSocketAddress("127.0.0.1", port), 5_000);
                Assert.fail("expected ConnectException when connecting to ClosedPort " + closed.address());
            } catch (ConnectException expected) {
                // expected
            }
        } finally {
            closed.close();
            closed.close();
        }
    }
}
