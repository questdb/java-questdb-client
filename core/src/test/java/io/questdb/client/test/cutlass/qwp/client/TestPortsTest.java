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

import java.net.BindException;
import java.net.ConnectException;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.net.ServerSocket;
import java.net.Socket;

public class TestPortsTest {

    @Test
    public void testClosedPortReservesPortRefusesConnectionsAndClosesBothSockets() throws Exception {
        TestPorts.ClosedPort closed = new TestPorts.ClosedPort();
        try {
            Assert.assertTrue("both ClosedPort sockets must stay open while held", closed.isOpen());
            int port = closed.port();
            Assert.assertTrue("port must be in [1, 65535], got " + port, port > 0 && port <= 65_535);
            Assert.assertEquals("127.0.0.1:" + port, closed.address());

            // Verify the port is actually held in the kernel port table (not released like findUnusedPort()).
            try (ServerSocket conflict = new ServerSocket()) {
                conflict.setReuseAddress(false);
                conflict.bind(new InetSocketAddress(InetAddress.getByName("127.0.0.1"), port), 1);
                Assert.fail("expected BindException because ClosedPort must hold 127.0.0.1:" + port + " reserved");
            } catch (BindException expected) {
                // expected
            }

            try (Socket probe = new Socket()) {
                probe.connect(new InetSocketAddress("127.0.0.1", port), 5_000);
                Assert.fail("expected ConnectException when connecting to ClosedPort " + closed.address());
            } catch (ConnectException expected) {
                // expected
            }
        } finally {
            closed.close();
            Assert.assertTrue("close() must close both underlying sockets", closed.isClosed());
            Assert.assertFalse("close() must leave neither socket open", closed.isOpen());
            closed.close();
            Assert.assertTrue("close() must remain idempotent", closed.isClosed());
        }
    }

    @Test
    public void testFindUnusedPortAndEphemeralSocketBindIpv4Loopback() throws Exception {
        InetAddress ipv4Loopback = InetAddress.getByAddress(new byte[]{127, 0, 0, 1});
        Assert.assertEquals(ipv4Loopback, TestPorts.ipv4Loopback());
        try (ServerSocket s = TestPorts.openEphemeralLoopbackServerSocket()) {
            Assert.assertEquals(ipv4Loopback, s.getInetAddress());
            int boundPort = s.getLocalPort();
            Assert.assertTrue("bound port must be in [1, 65535], got " + boundPort,
                    boundPort > 0 && boundPort <= 65_535);
        }
        int port = TestPorts.findUnusedPort();
        Assert.assertTrue("port must be in [1, 65535], got " + port, port > 0 && port <= 65_535);
    }

    @Test
    public void testFindUnusedPortsReturnsDistinctPortsAndRejectsNonPositive() throws Exception {
        int[] ports = TestPorts.findUnusedPorts(3);
        Assert.assertEquals(3, ports.length);
        for (int i = 0; i < ports.length; i++) {
            Assert.assertTrue("port must be in [1, 65535], got " + ports[i], ports[i] > 0 && ports[i] <= 65_535);
            for (int j = i + 1; j < ports.length; j++) {
                Assert.assertNotEquals("allocated ports must be distinct", ports[i], ports[j]);
            }
        }
        try {
            TestPorts.findUnusedPorts(0);
            Assert.fail("expected IllegalArgumentException for n=0");
        } catch (IllegalArgumentException expected) {
            // expected
        }
        try {
            TestPorts.findUnusedPorts(-1);
            Assert.fail("expected IllegalArgumentException for n=-1");
        } catch (IllegalArgumentException expected) {
            // expected
        }
    }
}
