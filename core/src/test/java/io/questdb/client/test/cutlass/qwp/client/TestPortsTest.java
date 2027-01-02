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

import io.questdb.client.test.cutlass.qwp.websocket.TestWebSocketServer;
import org.junit.Assert;
import org.junit.Test;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.FileOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.io.UncheckedIOException;
import java.net.BindException;
import java.net.ConnectException;
import java.net.Inet6Address;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.net.ServerSocket;
import java.net.Socket;
import java.nio.channels.ClosedByInterruptException;
import java.nio.channels.FileChannel;
import java.nio.channels.FileLock;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.nio.file.StandardOpenOption;
import java.util.List;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.locks.LockSupport;
import java.util.stream.Collectors;
import java.util.stream.Stream;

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

    @Test(timeout = 60_000)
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

        // 5. End-to-end 0-arg check in an isolated child JVM without -Djava.net.preferIPv6Addresses=true:
        // verifies the real 0-arg method and isIpv6LoopbackBindable() detect late System.setProperty() on IPv6 hosts.
        TestPorts.runForkedProbe(LatePreferIpv6PropertyProbe.class, 20L, false, null);
    }

    @Test
    public void testDestroyAndAwaitExitHandlesInterruptsUninterruptibly() {
        // 1. Mid-wait interrupt on an initially un-interrupted thread: retries until exit and restores interrupt flag.
        StubInterruptibleProcess midWaitProcess = new StubInterruptibleProcess(1);
        try {
            TestPorts.destroyAndAwaitExit(midWaitProcess);
            Assert.assertTrue("destroyForcibly must be invoked", midWaitProcess.destroyForciblyCalled.get());
            Assert.assertFalse("process must be awaited until not alive", midWaitProcess.isAlive());
            Assert.assertFalse("interrupt flag must be clear during waitFor", midWaitProcess.sawInterruptedDuringWait.get());
            Assert.assertEquals("waitFor must retry after InterruptedException", 2, midWaitProcess.waitCalls.get());
            Assert.assertTrue("interrupt status must be restored after mid-wait interrupt",
                    Thread.currentThread().isInterrupted());
        } finally {
            Thread.interrupted();
        }

        // 2. Pre-interrupted caller (zero mid-wait interrupts): clears flag before waitFor, awaits exit in one call,
        // and preserves the pre-existing interrupt status on return.
        StubInterruptibleProcess preInterruptedProcess = new StubInterruptibleProcess(0);
        Thread.currentThread().interrupt();
        try {
            TestPorts.destroyAndAwaitExit(preInterruptedProcess);
            Assert.assertTrue("destroyForcibly must be invoked", preInterruptedProcess.destroyForciblyCalled.get());
            Assert.assertFalse("process must be awaited until not alive", preInterruptedProcess.isAlive());
            Assert.assertFalse("pre-existing interrupt flag must be cleared before waitFor",
                    preInterruptedProcess.sawInterruptedDuringWait.get());
            Assert.assertEquals("waitFor must complete in a single call once pre-existing interrupt is cleared",
                    1, preInterruptedProcess.waitCalls.get());
            Assert.assertTrue("pre-existing interrupt status must be preserved",
                    Thread.currentThread().isInterrupted());
        } finally {
            Thread.interrupted();
        }
    }

    @Test
    public void testReadUtf8UninterruptiblyReadsFilesWhileInterruptedAndPreservesFlag() throws Exception {
        Path tempDir = Files.createTempDirectory("qdb-read-uninterruptible-");
        try {
            try {
                TestPorts.readUtf8Uninterruptibly(null);
                Assert.fail("expected IllegalArgumentException for null path");
            } catch (IllegalArgumentException expected) {
                // expected
            }
            Assert.assertFalse("null-path validation must not set interrupt flag",
                    Thread.currentThread().isInterrupted());

            Thread.currentThread().interrupt();
            try {
                TestPorts.readUtf8Uninterruptibly(null);
                Assert.fail("expected IllegalArgumentException for null path while interrupted");
            } catch (IllegalArgumentException expected) {
                Assert.assertTrue("null-path validation must preserve pre-existing interrupt flag",
                        Thread.currentThread().isInterrupted());
            } finally {
                Thread.interrupted();
            }

            // 1. Empty (0-byte) file while caller is interrupted.
            Path emptyFile = Files.createTempFile(tempDir, "empty-", ".log");
            Thread.currentThread().interrupt();
            try {
                Assert.assertEquals("", TestPorts.readUtf8Uninterruptibly(emptyFile));
                Assert.assertTrue("interrupt status must be preserved after reading empty file",
                        Thread.currentThread().isInterrupted());
            } finally {
                Thread.interrupted();
            }

            // 2. Multi-chunk UTF-8 file (> 16 KiB) with multi-byte characters split across both 8 KiB chunk boundaries.
            StringBuilder sb = new StringBuilder(17_000);
            // Place a 3-byte UTF-8 char (U+20AC = 0xE2 0x82 0xAC) at byte offsets 8_191..8_193 (splitting at 8_192).
            for (int i = 0; i < 8_191; i++) {
                sb.append((char) ('a' + (i % 26)));
            }
            sb.append('\u20ac');
            // Advance from byte offset 8_194 to 16_382, then place a 4-byte UTF-8 surrogate pair
            // (U+1F680 = 0xF0 0x9F 0x9A 0x80) at byte offsets 16_382..16_385 (splitting at 16_384).
            for (int i = 8_194; i < 16_382; i++) {
                sb.append((char) ('A' + (i % 26)));
            }
            sb.append("\uD83D\uDE80-\u65e5\u672c\u8a9e\n");
            String expectedContent = sb.toString();
            byte[] expectedBytes = expectedContent.getBytes(StandardCharsets.UTF_8);
            Assert.assertTrue("test payload must span at least three 8 KiB read chunks", expectedBytes.length > 16_384);
            Assert.assertEquals("byte 8_192 must be a UTF-8 continuation byte splitting U+20AC across chunk 1/2",
                    0x80, expectedBytes[8_192] & 0xC0);
            Assert.assertEquals("byte 16_384 must be a UTF-8 continuation byte splitting U+1F680 across chunk 2/3",
                    0x80, expectedBytes[16_384] & 0xC0);
            Path multiChunkFile = Files.createTempFile(tempDir, "multi-chunk-", ".log");
            Files.write(multiChunkFile, expectedBytes);

            Thread.currentThread().interrupt();
            try {
                Assert.assertEquals(expectedContent, TestPorts.readUtf8Uninterruptibly(multiChunkFile));
                Assert.assertTrue("interrupt status must be preserved after reading non-empty file",
                        Thread.currentThread().isInterrupted());
            } finally {
                Thread.interrupted();
            }

            // 3. Un-interrupted caller reads the same file without setting interrupt flag.
            Assert.assertEquals(expectedContent, TestPorts.readUtf8Uninterruptibly(multiChunkFile));
            Assert.assertFalse("interrupt status must remain clear for un-interrupted caller",
                    Thread.currentThread().isInterrupted());

            // 4. Missing file while interrupted surfaces IOException (not ClosedByInterruptException) and preserves flag.
            Path missingFile = tempDir.resolve("does-not-exist.log");
            Thread.currentThread().interrupt();
            try {
                TestPorts.readUtf8Uninterruptibly(missingFile);
                Assert.fail("expected IOException for missing file");
            } catch (ClosedByInterruptException unexpected) {
                throw new AssertionError("missing file must not fail with ClosedByInterruptException", unexpected);
            } catch (IOException expected) {
                Assert.assertTrue("interrupt status must be preserved on IOException",
                        Thread.currentThread().isInterrupted());
            } finally {
                Thread.interrupted();
            }
        } finally {
            Thread.interrupted();
            deleteDirectoryQuietly(tempDir);
        }
    }

    @Test(timeout = 60_000)
    public void testRunForkedIpv6PreferredProbeCapturesStdoutAndStderrOnFailure() throws Exception {
        Path logDir = Files.createTempDirectory("qdb-probe-fail-logs-");
        try {
            try {
                // Also exercises (String[]) null probeArgs handling.
                TestPorts.runForkedProbe(FailingProbe.class, 20L, true, logDir, (String[]) null);
                Assert.fail("expected AssertionError for failing child probe");
            } catch (AssertionError expected) {
                Assert.assertTrue("must include exit code, stdout, and stderr logs, got: " + expected.getMessage(),
                        expected.getMessage().contains("exit=7")
                                && expected.getMessage().contains("PROBE_MARKER_STDOUT")
                                && expected.getMessage().contains("PROBE_MARKER_STDERR"));
            }
            assertDirectoryEmpty(logDir, "temp probe log must be deleted after non-zero exit");
        } finally {
            deleteDirectoryQuietly(logDir);
        }
    }

    @Test(timeout = 60_000)
    public void testRunForkedIpv6PreferredProbeInterruptedWaitKillsChild() throws Exception {
        Path logDir = Files.createTempDirectory("qdb-probe-interrupt-logs-");
        Path lockFile = Files.createTempFile("qdb-probe-interrupt-lock-", ".lock");
        final Thread caller = Thread.currentThread();
        final AtomicBoolean stopInterrupter = new AtomicBoolean(false);
        final AtomicBoolean interrupterDelivered = new AtomicBoolean(false);
        Thread interrupter = new Thread(() -> {
            long deadlineNanos = System.nanoTime() + TimeUnit.SECONDS.toNanos(15L);
            while (!stopInterrupter.get() && deadlineNanos - System.nanoTime() > 0L) {
                try (FileChannel ch = FileChannel.open(lockFile, StandardOpenOption.WRITE);
                     FileLock lock = ch.tryLock()) {
                    if (lock == null) {
                        awaitTimedWaiting(caller, stopInterrupter, 2_000L);
                        if (!stopInterrupter.get()) {
                            interrupterDelivered.set(true);
                            caller.interrupt();
                        }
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
                TestPorts.runForkedProbe(SleepingProbe.class, 20L, true, logDir, lockFile.toString());
                Assert.fail("expected InterruptedException when caller is interrupted while awaiting child probe");
            } catch (InterruptedException expected) {
                // expected
            } finally {
                stopInterrupter.set(true);
                TestWebSocketServer.joinUninterruptibly(interrupter, 5_000L);
                Thread.interrupted();
            }
            Assert.assertFalse("interrupter thread must have exited before lock check", interrupter.isAlive());
            Assert.assertTrue("interrupter must have observed child lock and delivered interrupt",
                    interrupterDelivered.get());
            assertFileLockReleased(lockFile, "interrupted wait must forcibly terminate child and release lock");
            assertDirectoryEmpty(logDir, "temp probe log must be deleted after interrupted wait");
        } finally {
            stopInterrupter.set(true);
            TestWebSocketServer.joinUninterruptibly(interrupter, 5_000L);
            Thread.interrupted();
            deleteQuietly(lockFile);
            deleteDirectoryQuietly(logDir);
        }
    }

    @Test
    public void testRunForkedIpv6PreferredProbeRejectsInvalidArguments() throws Exception {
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
            TestPorts.runForkedIpv6PreferredProbe(PassingIpv6Probe.class, -1L);
            Assert.fail("expected IllegalArgumentException for negative timeoutSeconds");
        } catch (IllegalArgumentException expected) {
            // expected
        }
        try {
            TestPorts.runForkedIpv6PreferredProbe(PassingIpv6Probe.class, 5L, new String[]{null});
            Assert.fail("expected IllegalArgumentException for null probeArgs[0]");
        } catch (IllegalArgumentException expected) {
            // expected
        }
        try {
            TestPorts.runForkedIpv6PreferredProbe(PassingIpv6Probe.class, 5L, "arg-zero", null);
            Assert.fail("expected IllegalArgumentException for null probeArgs[1]");
        } catch (IllegalArgumentException expected) {
            // expected
        }
        Path logDir = Files.createTempDirectory("qdb-probe-invalid-args-");
        try {
            try {
                TestPorts.runForkedProbe(PassingIpv6Probe.class, 5L, true, logDir, (TestPorts.ProcessStarter) null);
                Assert.fail("expected IllegalArgumentException for null processStarter");
            } catch (IllegalArgumentException expected) {
                // expected
            }
            assertDirectoryEmpty(logDir, "null processStarter must be rejected before creating a temp log file");
            // Passing a non-existent logTempDir guarantees validation precedes Files.createTempFile even inside try/finally.
            try {
                TestPorts.runForkedProbe(
                        PassingIpv6Probe.class,
                        5L,
                        true,
                        logDir.resolve("does-not-exist"),
                        (TestPorts.ProcessStarter) null
                );
                Assert.fail("expected IllegalArgumentException for null processStarter before temp file creation");
            } catch (IllegalArgumentException expected) {
                // expected
            }
        } finally {
            deleteDirectoryQuietly(logDir);
        }
    }

    @Test(timeout = 60_000)
    public void testRunForkedIpv6PreferredProbeRunsWithEaPreferIpv6AndArgs() throws Exception {
        Path logDir = Files.createTempDirectory("qdb-probe-pass-logs-");
        try {
            TestPorts.runForkedProbe(PassingIpv6Probe.class, 20L, true, logDir, "arg-zero", "arg-one");
            assertDirectoryEmpty(logDir, "temp probe log must be deleted after successful probe");
        } finally {
            deleteDirectoryQuietly(logDir);
        }
        // Also exercise the public runForkedIpv6PreferredProbe entry point directly (logTempDir == null).
        TestPorts.runForkedIpv6PreferredProbe(PassingIpv6Probe.class, 20L, "arg-zero", "arg-one");
    }

    @Test(timeout = 60_000)
    public void testRunForkedIpv6PreferredProbeTimeoutKillsChildAndCapturesLogs() throws Exception {
        Path logDir = Files.createTempDirectory("qdb-probe-timeout-logs-");
        Path lockFile = Files.createTempFile("qdb-probe-timeout-lock-", ".lock");
        try {
            long startNanos = System.nanoTime();
            try {
                TestPorts.runForkedProbe(SleepingProbe.class, 5L, true, logDir, lockFile.toString());
                Assert.fail("expected AssertionError for timed-out child probe");
            } catch (AssertionError expected) {
                long elapsedMs = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - startNanos);
                Assert.assertTrue("must report timeout and captured child marker, got: " + expected.getMessage(),
                        expected.getMessage().contains("timed out")
                                && expected.getMessage().contains("PROBE_MARKER_SLEEP_LOCKED"));
                Assert.assertTrue("timed-out child must be forcibly terminated promptly, took " + elapsedMs + "ms",
                        elapsedMs < 20_000L);
            }
            assertFileLockReleased(lockFile, "timed-out child process must exit and release its OS file lock");
            assertDirectoryEmpty(logDir, "temp probe log must be deleted after timeout");
        } finally {
            deleteQuietly(lockFile);
            deleteDirectoryQuietly(logDir);
        }
    }

    @Test
    public void testRunForkedProbeNonZeroExitWhileInterruptedPreservesLogsAndInterruptFlag() throws Exception {
        Path logDir = Files.createTempDirectory("qdb-probe-nonzero-interrupt-logs-");
        try {
            StubInterruptibleProcess stub = StubInterruptibleProcess.alreadyExitedInterruptingCaller(7);
            try {
                TestPorts.runForkedProbe(FailingProbe.class, 5L, true, logDir, pb -> {
                    Path outputFile = pb.redirectOutput().file().toPath();
                    Assert.assertEquals("temp log file must be created inside logDir", logDir, outputFile.getParent());
                    Files.write(
                            outputFile,
                            "PROBE_MARKER_NONZERO_LOG\n".getBytes(StandardCharsets.UTF_8)
                    );
                    return stub;
                });
                Assert.fail("expected AssertionError for non-zero exit child probe");
            } catch (AssertionError expected) {
                Assert.assertTrue("must preserve exit code and captured child logs, got: " + expected.getMessage(),
                        expected.getMessage().contains("FailingProbe")
                                && expected.getMessage().contains("exit=7")
                                && expected.getMessage().contains("PROBE_MARKER_NONZERO_LOG"));
                Assert.assertTrue("interrupt status must be preserved after non-zero exit log read",
                        Thread.currentThread().isInterrupted());
            } finally {
                Thread.interrupted();
            }
            Assert.assertFalse("already-exited process must not be forcibly destroyed",
                    stub.destroyForciblyCalled.get());
            Assert.assertTrue("process stdin must be closed in finally", stub.stdinClosed.get());
            assertDirectoryEmpty(logDir, "temp probe log must be deleted after interrupted non-zero exit");
        } finally {
            deleteDirectoryQuietly(logDir);
        }
    }

    @Test
    public void testRunForkedProbeTimeoutInterruptedDuringTeardownPreservesLogsAndInterruptFlag() throws Exception {
        Path logDir = Files.createTempDirectory("qdb-probe-timeout-interrupt-logs-");
        try {
            StubInterruptibleProcess[] stubHolder = new StubInterruptibleProcess[1];
            try {
                TestPorts.runForkedProbe(SleepingProbe.class, 1L, true, logDir, pb -> {
                    Path outputFile = pb.redirectOutput().file().toPath();
                    Assert.assertEquals("temp log file must be created inside logDir", logDir, outputFile.getParent());
                    Files.write(
                            outputFile,
                            "PROBE_MARKER_TIMEOUT_STDOUT\n".getBytes(StandardCharsets.UTF_8)
                    );
                    stubHolder[0] = StubInterruptibleProcess.timeoutThenInterruptDuringTeardown(
                            outputFile,
                            "PROBE_MARKER_TEARDOWN_FLUSHED\n"
                    );
                    return stubHolder[0];
                });
                Assert.fail("expected AssertionError for timed-out child probe");
            } catch (AssertionError expected) {
                // PROBE_MARKER_TEARDOWN_FLUSHED is appended only when teardown exits after destroyForcibly,
                // proving destroyAndAwaitExit completed before logs were read while the caller was interrupted.
                Assert.assertTrue("must preserve timeout message and pre/post-teardown logs, got: " + expected.getMessage(),
                        expected.getMessage().contains("SleepingProbe")
                                && expected.getMessage().contains("timed out after 1s")
                                && expected.getMessage().contains("PROBE_MARKER_TIMEOUT_STDOUT")
                                && expected.getMessage().contains("PROBE_MARKER_TEARDOWN_FLUSHED"));
                Assert.assertTrue("interrupt status restored by destroyAndAwaitExit must be preserved",
                        Thread.currentThread().isInterrupted());
            } finally {
                Thread.interrupted();
            }
            StubInterruptibleProcess stub = stubHolder[0];
            Assert.assertNotNull("processStarter must have created stub process", stub);
            Assert.assertTrue("destroyForcibly must be invoked on timeout", stub.destroyForciblyCalled.get());
            Assert.assertFalse("timed-out process must be awaited until exit", stub.isAlive());
            Assert.assertEquals("expected 1 timeout wait + 1 interrupted teardown wait + 1 completed teardown wait",
                    3, stub.waitCalls.get());
            Assert.assertTrue("process stdin must be closed in finally", stub.stdinClosed.get());
            assertDirectoryEmpty(logDir, "temp probe log must be deleted after interrupted timeout");
        } finally {
            deleteDirectoryQuietly(logDir);
        }
    }

    private static void assertDirectoryEmpty(Path dir, String message) throws IOException {
        try (Stream<Path> entries = Files.list(dir)) {
            List<Path> remaining = entries.collect(Collectors.toList());
            Assert.assertTrue(message + ", found: " + remaining, remaining.isEmpty());
        }
    }

    private static void assertFileLockReleased(Path lockFile, String message) throws IOException {
        try (FileChannel ch = FileChannel.open(lockFile, StandardOpenOption.WRITE);
             FileLock lock = ch.tryLock()) {
            Assert.assertNotNull(message, lock);
        }
    }

    private static void awaitTimedWaiting(Thread target, AtomicBoolean stop, long timeoutMillis) {
        long deadlineNanos = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(timeoutMillis);
        while (!stop.get() && deadlineNanos - System.nanoTime() > 0L) {
            if (target.getState() == Thread.State.TIMED_WAITING) {
                return;
            }
            LockSupport.parkNanos(TimeUnit.MILLISECONDS.toNanos(1L));
        }
    }

    private static void deleteDirectoryQuietly(Path dir) {
        try (Stream<Path> entries = Files.list(dir)) {
            for (Path entry : entries.collect(Collectors.toList())) {
                deleteQuietly(entry);
            }
        } catch (IOException ignored) {
            // best-effort temp dir cleanup
        }
        deleteQuietly(dir);
    }

    private static void deleteQuietly(Path path) {
        try {
            Files.deleteIfExists(path);
        } catch (IOException ignored) {
            // best-effort temp file cleanup
        }
    }

    public static final class FailingProbe {
        public static void main(String[] args) {
            Assert.assertEquals("expected zero probe args", 0, args.length);
            System.out.println("PROBE_MARKER_STDOUT");
            System.out.flush();
            System.err.println("PROBE_MARKER_STDERR");
            System.err.flush();
            System.exit(7);
        }
    }

    public static final class LatePreferIpv6PropertyProbe {
        public static void main(String[] args) {
            Assert.assertEquals("probe must start with explicit -Djava.net.preferIPv6Addresses=false",
                    "false", System.getProperty("java.net.preferIPv6Addresses"));
            InetAddress loopback = InetAddress.getLoopbackAddress();
            Assert.assertFalse("loopback must initially be IPv4 when preferIPv6Addresses is false, got: " + loopback,
                    loopback instanceof Inet6Address);

            boolean hostSupportsIpv6 = false;
            try (ServerSocket probe = new ServerSocket(0, 1, InetAddress.getByName("::1"))) {
                hostSupportsIpv6 = probe.getLocalPort() > 0;
            } catch (IOException ignored) {
                // IPv4-only host; mismatch path is already covered by the 3-arg unit test.
            }

            // While java.net.preferIPv6Addresses is false, the 0-arg check must be a no-op even on IPv6-capable hosts.
            TestPorts.assertPreferIpv6LoopbackActiveIfHostSupportsIpv6();

            System.setProperty("java.net.preferIPv6Addresses", "true");
            if (hostSupportsIpv6) {
                try {
                    TestPorts.assertPreferIpv6LoopbackActiveIfHostSupportsIpv6();
                    Assert.fail("expected 0-arg assertPreferIpv6LoopbackActiveIfHostSupportsIpv6() to fail when "
                            + "java.net.preferIPv6Addresses=true was set after InetAddress initialization");
                } catch (AssertionError expected) {
                    Assert.assertTrue("error must mention preferIPv6Addresses and 127.0.0.1, got: " + expected.getMessage(),
                            expected.getMessage().contains("-Djava.net.preferIPv6Addresses=true")
                                    && expected.getMessage().contains("127.0.0.1"));
                }
            } else {
                TestPorts.assertPreferIpv6LoopbackActiveIfHostSupportsIpv6();
            }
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
            Assert.assertArrayEquals("all probeArgs must be forwarded in order",
                    new String[]{"arg-zero", "arg-one"}, args);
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

    private static final class StubInterruptibleProcess extends Process {
        private final AtomicBoolean alive;
        private final AtomicBoolean destroyForciblyCalled = new AtomicBoolean(false);
        private final int exitCode;
        private final InitialWaitMode initialWaitMode;
        private final int interruptsBeforeExit;
        private final AtomicBoolean sawInterruptedDuringWait = new AtomicBoolean(false);
        private final OutputStream stdin;
        private final AtomicBoolean stdinClosed = new AtomicBoolean(false);
        private final Path teardownLogFile;
        private final String teardownLogMarker;
        private final AtomicInteger waitCalls = new AtomicInteger(0);

        private StubInterruptibleProcess(int interruptsBeforeExit) {
            this(InitialWaitMode.TEARDOWN_ONLY, 137, interruptsBeforeExit, null, null);
        }

        private StubInterruptibleProcess(
                InitialWaitMode initialWaitMode,
                int exitCode,
                int interruptsBeforeExit,
                Path teardownLogFile,
                String teardownLogMarker
        ) {
            this.initialWaitMode = initialWaitMode;
            this.alive = new AtomicBoolean(initialWaitMode != InitialWaitMode.EXIT_AND_INTERRUPT);
            this.exitCode = exitCode;
            this.interruptsBeforeExit = interruptsBeforeExit;
            this.teardownLogFile = teardownLogFile;
            this.teardownLogMarker = teardownLogMarker;
            this.stdin = new ByteArrayOutputStream() {
                @Override
                public void close() throws IOException {
                    stdinClosed.set(true);
                    super.close();
                }
            };
        }

        @Override
        public void destroy() {
            alive.set(false);
        }

        @Override
        public Process destroyForcibly() {
            destroyForciblyCalled.set(true);
            return this;
        }

        @Override
        public int exitValue() {
            if (alive.get()) {
                throw new IllegalThreadStateException("still alive");
            }
            return exitCode;
        }

        @Override
        public InputStream getErrorStream() {
            return new ByteArrayInputStream(new byte[0]);
        }

        @Override
        public InputStream getInputStream() {
            return new ByteArrayInputStream(new byte[0]);
        }

        @Override
        public OutputStream getOutputStream() {
            return stdin;
        }

        @Override
        public boolean isAlive() {
            return alive.get();
        }

        @Override
        public int waitFor() throws InterruptedException {
            waitFor(1L, TimeUnit.SECONDS);
            return exitValue();
        }

        @Override
        public boolean waitFor(long timeout, TimeUnit unit) throws InterruptedException {
            int call = waitCalls.incrementAndGet();
            if (call == 1 && initialWaitMode == InitialWaitMode.TIMEOUT) {
                return false;
            }
            if (call == 1 && initialWaitMode == InitialWaitMode.EXIT_AND_INTERRUPT) {
                Thread.currentThread().interrupt();
                return true;
            }
            if (Thread.currentThread().isInterrupted()) {
                sawInterruptedDuringWait.set(true);
            }
            int teardownCall = initialWaitMode == InitialWaitMode.TIMEOUT ? call - 1 : call;
            if (teardownCall <= interruptsBeforeExit) {
                throw new InterruptedException("simulated mid-wait interrupt #" + teardownCall);
            }
            if (teardownLogFile != null && teardownLogMarker != null) {
                if (!destroyForciblyCalled.get()) {
                    throw new IllegalStateException("expected destroyForcibly before teardown exit");
                }
                try (FileOutputStream out = new FileOutputStream(teardownLogFile.toFile(), true)) {
                    out.write(teardownLogMarker.getBytes(StandardCharsets.UTF_8));
                } catch (IOException e) {
                    throw new UncheckedIOException(e);
                }
            }
            alive.set(false);
            return true;
        }

        static StubInterruptibleProcess alreadyExitedInterruptingCaller(int exitCode) {
            return new StubInterruptibleProcess(InitialWaitMode.EXIT_AND_INTERRUPT, exitCode, 0, null, null);
        }

        static StubInterruptibleProcess timeoutThenInterruptDuringTeardown(
                Path teardownLogFile,
                String teardownLogMarker
        ) {
            return new StubInterruptibleProcess(
                    InitialWaitMode.TIMEOUT,
                    137,
                    1,
                    teardownLogFile,
                    teardownLogMarker
            );
        }

        private enum InitialWaitMode {
            EXIT_AND_INTERRUPT,
            TEARDOWN_ONLY,
            TIMEOUT
        }
    }
}
