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

import java.io.ByteArrayOutputStream;
import java.io.Closeable;
import java.io.File;
import java.io.FileInputStream;
import java.io.IOException;
import java.net.Inet6Address;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.net.ServerSocket;
import java.net.Socket;
import java.net.SocketAddress;
import java.net.SocketTimeoutException;
import java.net.UnknownHostException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.concurrent.TimeUnit;
import java.util.function.BooleanSupplier;
import java.util.function.Supplier;

public final class TestPorts {
    private static final InetAddress IPV4_LOOPBACK = createIpv4Loopback();

    private TestPorts() {
    }

    /**
     * When running with {@code -Djava.net.preferIPv6Addresses=true}, verifies that
     * {@link InetAddress#getLoopbackAddress()} actually resolved to an IPv6 address whenever the
     * host supports IPv6 loopback ({@code ::1}), so forked probes cannot silently become no-ops on
     * dual-stack hosts.
     */
    public static void assertPreferIpv6LoopbackActiveIfHostSupportsIpv6() {
        assertPreferIpv6LoopbackActiveIfHostSupportsIpv6(
                Boolean.parseBoolean(System.getProperty("java.net.preferIPv6Addresses")),
                TestPorts::isIpv6LoopbackBindable,
                InetAddress::getLoopbackAddress
        );
    }

    static void assertPreferIpv6LoopbackActiveIfHostSupportsIpv6(
            boolean preferIpv6Addresses,
            BooleanSupplier ipv6BindableSupplier,
            Supplier<InetAddress> loopbackAddressSupplier
    ) {
        if (!preferIpv6Addresses) {
            return;
        }
        if (ipv6BindableSupplier.getAsBoolean()) {
            InetAddress loopback = loopbackAddressSupplier.get();
            if (!(loopback instanceof Inet6Address)) {
                throw new AssertionError("expected InetAddress.getLoopbackAddress() to return IPv6 ::1 under "
                        + "-Djava.net.preferIPv6Addresses=true on IPv6-capable host, got: "
                        + loopback);
            }
        }
    }

    private static boolean isIpv6LoopbackBindable() {
        try (ServerSocket probe = new ServerSocket(0, 1, InetAddress.getByName("::1"))) {
            return probe.getLocalPort() > 0;
        } catch (IOException ignored) {
            // Host does not support IPv6 loopback; JVM falls back to 127.0.0.1.
            return false;
        }
    }

    public static int findUnusedPort() {
        try (ServerSocket s = openEphemeralLoopbackServerSocket()) {
            return s.getLocalPort();
        } catch (IOException e) {
            throw new RuntimeException("failed to allocate an ephemeral port", e);
        }
    }

    /**
     * Allocates {@code n} DISTINCT ephemeral ports. All {@code n} probe
     * sockets are held open simultaneously, so the kernel is forced to hand
     * out {@code n} different ports; they are closed together only after
     * every port has been collected.
     * <p>
     * Do NOT emulate this with repeated {@link #findUnusedPort()} calls:
     * that helper is bind-close-return, and once its probe socket closes the
     * port returns to the kernel's ephemeral pool — Linux readily hands the
     * just-released port straight back to the next {@code bind(0)}, so two
     * back-to-back calls can return the SAME port. That exact race made a
     * multi-addr config fail validation with "duplicate addr entry" in CI.
     */
    public static int[] findUnusedPorts(int n) {
        if (n <= 0) {
            throw new IllegalArgumentException("n must be > 0: " + n);
        }
        ServerSocket[] sockets = new ServerSocket[n];
        int[] ports = new int[n];
        try {
            for (int i = 0; i < n; i++) {
                sockets[i] = openEphemeralLoopbackServerSocket();
                ports[i] = sockets[i].getLocalPort();
            }
            return ports;
        } catch (IOException e) {
            throw new RuntimeException("failed to allocate " + n + " ephemeral ports", e);
        } finally {
            for (ServerSocket s : sockets) {
                if (s != null) {
                    try {
                        s.close();
                    } catch (IOException ignored) {
                        // best-effort; the probe socket carries no state
                    }
                }
            }
        }
    }

    /**
     * Returns the explicit IPv4 loopback address ({@code 127.0.0.1}), independent of
     * {@code -Djava.net.preferIPv6Addresses}.
     */
    public static InetAddress ipv4Loopback() {
        return IPV4_LOOPBACK;
    }

    /**
     * Opens an ephemeral {@link ServerSocket} bound explicitly to IPv4 loopback ({@code 127.0.0.1}).
     * Shared by {@link #findUnusedPort()} and {@link #findUnusedPorts(int)} so ephemeral port probes
     * always inspect the IPv4 loopback namespace that the native {@code Net} layer dials.
     */
    public static ServerSocket openEphemeralLoopbackServerSocket() throws IOException {
        return new ServerSocket(0, 50, IPV4_LOOPBACK);
    }

    /**
     * Runs {@code probeMainClass} in a fresh child JVM with {@code -ea} and
     * {@code -Djava.net.preferIPv6Addresses=true}, forwarding optional {@code probeArgs},
     * capturing combined stdout/stderr and failing with the full child output on timeout or
     * non-zero exit. Safely awaits forced child termination before deleting the temporary log
     * file so cleanup never leaks handles or masks a primary failure.
     */
    public static void runForkedIpv6PreferredProbe(
            Class<?> probeMainClass,
            long timeoutSeconds,
            String... probeArgs
    ) throws Exception {
        runForkedProbe(probeMainClass, timeoutSeconds, true, null, probeArgs);
    }

    static void runForkedProbe(
            Class<?> probeMainClass,
            long timeoutSeconds,
            boolean preferIpv6Addresses,
            Path logTempDir,
            String... probeArgs
    ) throws Exception {
        runForkedProbe(probeMainClass, timeoutSeconds, preferIpv6Addresses, logTempDir, ProcessBuilder::start, probeArgs);
    }

    static void runForkedProbe(
            Class<?> probeMainClass,
            long timeoutSeconds,
            boolean preferIpv6Addresses,
            Path logTempDir,
            ProcessStarter processStarter,
            String... probeArgs
    ) throws Exception {
        if (probeMainClass == null) {
            throw new IllegalArgumentException("probeMainClass must not be null");
        }
        if (timeoutSeconds <= 0L) {
            throw new IllegalArgumentException("timeoutSeconds must be > 0: " + timeoutSeconds);
        }
        if (processStarter == null) {
            throw new IllegalArgumentException("processStarter must not be null");
        }
        if (probeArgs != null) {
            for (int i = 0; i < probeArgs.length; i++) {
                if (probeArgs[i] == null) {
                    throw new IllegalArgumentException("probeArgs[" + i + "] must not be null");
                }
            }
        }
        Path output = logTempDir != null
                ? Files.createTempFile(logTempDir, "qdb-ipv4-bind-probe-", ".log")
                : Files.createTempFile("qdb-ipv4-bind-probe-", ".log");
        String modeDesc = preferIpv6Addresses
                ? " under -Djava.net.preferIPv6Addresses=true"
                : "";
        Process process = null;
        try {
            String java = System.getProperty("java.home") + File.separator + "bin" + File.separator + "java";
            String classpath = buildChildClasspath();
            List<String> command = new ArrayList<String>(6 + (probeArgs != null ? probeArgs.length : 0));
            command.add(java);
            command.add("-ea");
            command.add("-Djava.net.preferIPv6Addresses=" + preferIpv6Addresses);
            command.add("-cp");
            command.add(classpath);
            command.add(probeMainClass.getName());
            if (probeArgs != null) {
                Collections.addAll(command, probeArgs);
            }
            ProcessBuilder pb = new ProcessBuilder(command);
            pb.redirectErrorStream(true);
            pb.redirectOutput(output.toFile());
            process = processStarter.start(pb);
            boolean finished = process.waitFor(timeoutSeconds, TimeUnit.SECONDS);
            if (!finished) {
                // Terminate before reading logs so a chatty timed-out child cannot grow the file while draining it.
                destroyAndAwaitExit(process);
                String logs = readUtf8Uninterruptibly(output);
                throw new AssertionError("child JVM probe " + probeMainClass.getSimpleName()
                        + " timed out after " + timeoutSeconds + "s" + modeDesc + ":\n" + logs);
            }
            int exitCode = process.exitValue();
            if (exitCode != 0) {
                String logs = readUtf8Uninterruptibly(output);
                throw new AssertionError("child JVM probe " + probeMainClass.getSimpleName()
                        + " failed (exit=" + exitCode + ")" + modeDesc + ":\n" + logs);
            }
        } finally {
            if (process != null) {
                if (process.isAlive()) {
                    destroyAndAwaitExit(process);
                }
                try {
                    process.getOutputStream().close();
                } catch (IOException ignored) {
                    // Best-effort pipe fd cleanup; never mask a primary failure.
                }
            }
            try {
                Files.deleteIfExists(output);
            } catch (IOException ignored) {
                // Best-effort temp log cleanup; never mask a primary failure.
            }
        }
    }

    private static String buildChildClasspath() {
        String cp = System.getProperty("java.class.path", "");
        String mp = System.getProperty("jdk.module.path", "");
        if (mp == null || mp.isEmpty()) {
            return cp;
        }
        if (cp == null || cp.isEmpty()) {
            return mp;
        }
        return cp + File.pathSeparator + mp;
    }

    private static InetAddress createIpv4Loopback() {
        try {
            return InetAddress.getByAddress(new byte[]{127, 0, 0, 1});
        } catch (UnknownHostException e) {
            throw new AssertionError("invalid IPv4 loopback literal", e);
        }
    }

    static void destroyAndAwaitExit(Process process) {
        process.destroyForcibly();
        boolean interrupted = Thread.interrupted();
        long deadlineNanos = System.nanoTime() + TimeUnit.SECONDS.toNanos(5L);
        try {
            while (process.isAlive()) {
                long remainingNanos = deadlineNanos - System.nanoTime();
                if (remainingNanos <= 0L) {
                    break;
                }
                try {
                    if (process.waitFor(Math.max(1L, TimeUnit.NANOSECONDS.toMillis(remainingNanos)), TimeUnit.MILLISECONDS)) {
                        break;
                    }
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

    static String readUtf8Uninterruptibly(Path path) throws IOException {
        if (path == null) {
            throw new IllegalArgumentException("path must not be null");
        }
        File file = path.toFile();
        long fileSize = file.length();
        int initialCapacity = fileSize > 0L ? (int) Math.min(fileSize, 1_048_576L) : 32;
        ByteArrayOutputStream out = new ByteArrayOutputStream(initialCapacity);
        byte[] buf = new byte[8_192];
        // Stream via FileInputStream rather than Files.readAllBytes/newInputStream, which back onto
        // InterruptibleChannel (FileChannel) and throw ClosedByInterruptException when the caller is interrupted.
        try (FileInputStream in = new FileInputStream(file)) {
            int read;
            while ((read = in.read(buf)) != -1) {
                out.write(buf, 0, read);
            }
        }
        return out.toString(StandardCharsets.UTF_8.name());
    }

    /**
     * A loopback TCP port that refuses new connections with {@code ECONNREFUSED} while
     * remaining reserved in the kernel's port table for the lifetime of this handle.
     * <p>
     * Holds an established loopback connection ({@code 127.0.0.1:port <-> 127.0.0.1:peer})
     * with no listening socket on {@code port}. Because {@code port} stays occupied by the
     * open connection, ephemeral {@code bind(0)} allocations will not hand it out to another
     * process, and a client connecting to {@code 127.0.0.1:port} receives a TCP RST instead
     * of hitting a close-then-connect TOCTOU race. A socket that is only bound without
     * connecting is insufficient because macOS silently drops SYNs to {@code TCPS_CLOSED}
     * sockets, causing connect timeouts.
     * <p>
     * Platform notes: on Linux, {@code SO_REUSEADDR=false} on the held socket also blocks
     * explicit {@code SO_REUSEADDR=true} binds on the same port; on BSD/macOS and Windows,
     * an unrelated process explicitly binding this exact port with {@code SO_REUSEADDR=true}
     * could still bind, and Windows incurs TCP SYN-retry latency (~1-2s) on refused loopback
     * dials. Prefer an injected dial hook (e.g. {@code SocketConnector}) when a real kernel
     * {@code connect(2)} syscall is not under test.
     */
    public static final class ClosedPort implements Closeable {
        private final Socket peer;
        private final Socket socket;

        public ClosedPort() throws IOException {
            Socket local = new Socket();
            Socket accepted = null;
            try {
                local.setReuseAddress(false);
                local.bind(new InetSocketAddress(IPV4_LOOPBACK, 0));
                try (ServerSocket listener = new ServerSocket()) {
                    listener.setReuseAddress(false);
                    listener.bind(new InetSocketAddress(IPV4_LOOPBACK, 0), 4);
                    local.connect(listener.getLocalSocketAddress(), 5_000);
                    SocketAddress expectedRemote = local.getLocalSocketAddress();
                    long deadlineNanos = System.nanoTime() + TimeUnit.SECONDS.toNanos(5L);
                    while (true) {
                        long remainingMs = TimeUnit.NANOSECONDS.toMillis(deadlineNanos - System.nanoTime());
                        if (remainingMs <= 0L) {
                            throw new SocketTimeoutException("timed out accepting loopback peer for ClosedPort");
                        }
                        listener.setSoTimeout((int) Math.min(remainingMs, Integer.MAX_VALUE));
                        Socket candidate = listener.accept();
                        if (expectedRemote.equals(candidate.getRemoteSocketAddress())) {
                            accepted = candidate;
                            break;
                        }
                        candidate.close();
                    }
                }
                this.socket = local;
                this.peer = accepted;
            } catch (Throwable t) {
                closeQuietly(accepted, t);
                closeQuietly(local, t);
                if (t instanceof IOException) {
                    throw (IOException) t;
                }
                if (t instanceof RuntimeException) {
                    throw (RuntimeException) t;
                }
                throw (Error) t;
            }
        }

        private static void closeQuietly(Socket s, Throwable primary) {
            if (s != null) {
                try {
                    s.close();
                } catch (IOException suppressed) {
                    primary.addSuppressed(suppressed);
                }
            }
        }

        public String address() {
            return "127.0.0.1:" + port();
        }

        @Override
        public void close() throws IOException {
            IOException first = null;
            try {
                socket.close();
            } catch (IOException e) {
                first = e;
            }
            try {
                peer.close();
            } catch (IOException e) {
                if (first == null) {
                    first = e;
                } else {
                    first.addSuppressed(e);
                }
            }
            if (first != null) {
                throw first;
            }
        }

        public int port() {
            return socket.getLocalPort();
        }

        boolean isClosed() {
            return socket.isClosed() && peer.isClosed();
        }

        boolean isOpen() {
            return !socket.isClosed() && !peer.isClosed();
        }
    }

    @FunctionalInterface
    interface ProcessStarter {
        Process start(ProcessBuilder pb) throws IOException;
    }
}
