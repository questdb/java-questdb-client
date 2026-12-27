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

import java.io.IOException;
import java.net.BindException;
import java.net.ConnectException;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.net.ServerSocket;
import java.net.Socket;
import java.nio.channels.FileChannel;
import java.nio.channels.FileLock;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.nio.file.StandardOpenOption;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.locks.LockSupport;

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

    @Test
    public void testAssertPreferIpv6LoopbackActiveIfHostSupportsIpv6() throws Exception {
        InetAddress ipv4Loopback = InetAddress.getByAddress(new byte[]{127, 0, 0, 1});
        InetAddress ipv6Loopback = InetAddress.getByName("::1");

        // 1. When preferIPv6Addresses is false, short-circuit without probing ::1 or loopback.
        TestPorts.assertPreferIpv6LoopbackActiveIfHostSupportsIpv6(
                false,
                () -> {
                    throw new AssertionError("must not probe IPv6 bindability when preferIPv6Addresses is false");
                },
                () -> {
                    throw new AssertionError("must not query loopback address when preferIPv6Addresses is false");
                }
        );

        // 2. When host cannot bind ::1 (IPv4-only host), return without error or loopback check.
        TestPorts.assertPreferIpv6LoopbackActiveIfHostSupportsIpv6(
                true,
                () -> false,
                () -> {
                    throw new AssertionError("must not query loopback address on IPv4-only host");
                }
        );

        // 3. When host supports ::1 and loopback is IPv6 ::1, succeed.
        TestPorts.assertPreferIpv6LoopbackActiveIfHostSupportsIpv6(
                true,
                () -> true,
                () -> ipv6Loopback
        );

        // 4. Failure branch: host supports ::1 under preferIPv6Addresses=true, but loopback is IPv4 127.0.0.1.
        try {
            TestPorts.assertPreferIpv6LoopbackActiveIfHostSupportsIpv6(
                    true,
                    () -> true,
                    () -> ipv4Loopback
            );
            Assert.fail("expected AssertionError when loopback is IPv4 on IPv6-capable host");
        } catch (AssertionError expected) {
            Assert.assertTrue("error must identify preferIPv6Addresses and actual loopback, got: " + expected.getMessage(),
                    expected.getMessage().contains("-Djava.net.preferIPv6Addresses=true")
                            && expected.getMessage().contains("127.0.0.1"));
        }
    }

    @Test(timeout = 30_000)
    public void testRunForkedIpv6PreferredProbeHandlesSuccessFailureAndTimeout() throws Exception {
        // 0. Invalid arguments are rejected before spawning a child JVM.
        try {
            TestPorts.runForkedIpv6PreferredProbe(null, 5L);
            Assert.fail("expected IllegalArgumentException for null probeMainClass");
        } catch (IllegalArgumentException expected) {
            // expected
        }
        try {
            TestPorts.runForkedIpv6PreferredProbe(PassingIpv6Probe.class, 0L);
            Assert.fail("expected IllegalArgumentException for timeoutSeconds=0");
        } catch (IllegalArgumentException expected) {
            // expected
        }
        try {
            TestPorts.runForkedIpv6PreferredProbe(PassingIpv6Probe.class, 5L, new String[]{null});
            Assert.fail("expected IllegalArgumentException for null probeArgs element");
        } catch (IllegalArgumentException expected) {
            // expected
        }

        // 1. Success path: child runs with -ea and -Djava.net.preferIPv6Addresses=true and passes.
        TestPorts.runForkedIpv6PreferredProbe(PassingIpv6Probe.class, 20L);

        // 2. Non-zero exit path: surfaces both stdout and stderr in AssertionError.
        try {
            TestPorts.runForkedIpv6PreferredProbe(FailingProbe.class, 20L);
            Assert.fail("expected AssertionError for failing child probe");
        } catch (AssertionError expected) {
            Assert.assertTrue("must include exit code, stdout, and stderr logs, got: " + expected.getMessage(),
                    expected.getMessage().contains("exit=7")
                            && expected.getMessage().contains("PROBE_MARKER_STDOUT")
                            && expected.getMessage().contains("PROBE_MARKER_STDERR"));
        }

        // 3. Timeout path: forcibly terminates child, releases child-held OS file lock before returning,
        // and includes child output in the timeout AssertionError.
        Path timeoutLockFile = Files.createTempFile("qdb-probe-timeout-lock-", ".lock");
        try {
            long startNanos = System.nanoTime();
            try {
                TestPorts.runForkedIpv6PreferredProbe(SleepingProbe.class, 3L, timeoutLockFile.toString());
                Assert.fail("expected AssertionError for timed-out child probe");
            } catch (AssertionError expected) {
                long elapsedMs = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - startNanos);
                Assert.assertTrue("must report timeout and captured child marker, got: " + expected.getMessage(),
                        expected.getMessage().contains("timed out")
                                && expected.getMessage().contains("PROBE_MARKER_SLEEP_LOCKED"));
                Assert.assertTrue("timed-out child must be forcibly terminated promptly, took " + elapsedMs + "ms",
                        elapsedMs < 15_000L);
            }
            assertFileLockReleased(timeoutLockFile, "timed-out child process must exit and release its OS file lock");
        } finally {
            deleteQuietly(timeoutLockFile);
        }

        // 4. Interrupted wait path: interrupting waitFor still forcibly terminates the child in finally.
        Path interruptLockFile = Files.createTempFile("qdb-probe-interrupt-lock-", ".lock");
        final Thread caller = Thread.currentThread();
        final AtomicBoolean stopInterrupter = new AtomicBoolean(false);
        Thread interrupter = new Thread(() -> {
            long deadlineNanos = System.nanoTime() + TimeUnit.SECONDS.toNanos(15L);
            while (!stopInterrupter.get() && deadlineNanos - System.nanoTime() > 0L) {
                try (FileChannel ch = FileChannel.open(interruptLockFile, StandardOpenOption.WRITE);
                     FileLock lock = ch.tryLock()) {
                    if (lock == null) {
                        caller.interrupt();
                        return;
                    }
                } catch (IOException ignored) {
                    // retry until deadline
                }
                LockSupport.parkNanos(TimeUnit.MILLISECONDS.toNanos(10L));
            }
        }, "probe-wait-interrupter");
        interrupter.setDaemon(true);
        try {
            interrupter.start();
            try {
                TestPorts.runForkedIpv6PreferredProbe(SleepingProbe.class, 30L, interruptLockFile.toString());
                Assert.fail("expected InterruptedException when caller is interrupted while awaiting child probe");
            } catch (InterruptedException expected) {
                // expected
            }
            assertFileLockReleased(interruptLockFile, "interrupted wait must forcibly terminate child and release lock");
        } finally {
            stopInterrupter.set(true);
            joinUninterruptibly(interrupter, 5_000L);
            Thread.interrupted();
            deleteQuietly(interruptLockFile);
        }
    }

    private static void assertFileLockReleased(Path lockFile, String message) throws IOException {
        try (FileChannel ch = FileChannel.open(lockFile, StandardOpenOption.WRITE);
             FileLock lock = ch.tryLock()) {
            Assert.assertNotNull(message, lock);
        }
    }

    private static void deleteQuietly(Path path) {
        try {
            Files.deleteIfExists(path);
        } catch (IOException ignored) {
            // best-effort temp file cleanup
        }
    }

    private static void joinUninterruptibly(Thread thread, long timeoutMillis) {
        boolean interrupted = Thread.interrupted();
        long deadlineNanos = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(timeoutMillis);
        try {
            while (thread.isAlive()) {
                long remainingNanos = deadlineNanos - System.nanoTime();
                if (remainingNanos <= 0L) {
                    break;
                }
                try {
                    thread.join(Math.max(1L, TimeUnit.NANOSECONDS.toMillis(remainingNanos)));
                } catch (InterruptedException e) {
                    interrupted = true;
                }
            }
        } finally {
            if (interrupted) {
                Thread.currentThread().interrupt();
            }
        }
    }

    public static final class FailingProbe {
        public static void main(String[] args) {
            System.out.println("PROBE_MARKER_STDOUT");
            System.out.flush();
            System.err.println("PROBE_MARKER_STDERR");
            System.err.flush();
            System.exit(7);
        }
    }

    public static final class PassingIpv6Probe {
        public static void main(String[] args) {
            boolean assertionTripped = false;
            try {
                assert false : "probe -ea check";
            } catch (AssertionError expected) {
                assertionTripped = true;
            }
            Assert.assertTrue("child probe must run with -ea", assertionTripped);
            Assert.assertTrue("preferIPv6Addresses must be true",
                    Boolean.parseBoolean(System.getProperty("java.net.preferIPv6Addresses")));
            TestPorts.assertPreferIpv6LoopbackActiveIfHostSupportsIpv6();
        }
    }

    public static final class SleepingProbe {
        public static void main(String[] args) throws Exception {
            if (args.length < 1) {
                throw new IllegalArgumentException("lock file path argument required");
            }
            try (FileChannel channel = FileChannel.open(Paths.get(args[0]), StandardOpenOption.WRITE);
                 FileLock lock = channel.lock()) {
                if (lock == null) {
                    throw new IllegalStateException("FileChannel.lock() returned null");
                }
                System.out.println("PROBE_MARKER_SLEEP_LOCKED");
                System.out.flush();
                Thread.sleep(60_000L);
            }
        }
    }
}
