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

package io.questdb.client.test.cutlass.qwp.client.managed;

import io.questdb.client.cutlass.qwp.client.managed.CoordinatorDiscoveryClient;
import io.questdb.client.cutlass.qwp.client.managed.CoordinatorDiscoveryConfig;
import io.questdb.client.cutlass.qwp.client.managed.DiscoverySnapshot;
import io.questdb.client.cutlass.qwp.client.managed.ManagedCursor;
import io.questdb.client.cutlass.qwp.client.managed.ManagedDiscoveryClient;
import io.questdb.client.cutlass.qwp.client.managed.ManagedDiscoveryClient.LookupResult;
import io.questdb.client.cutlass.qwp.client.managed.ManagedDiscoveryClient.WatchHandle;
import io.questdb.client.cutlass.qwp.client.managed.ManagedDiscoveryClient.WatchListener;
import io.questdb.client.cutlass.qwp.client.managed.PrimaryProjection;
import io.questdb.client.test.cutlass.qwp.client.managed.ManagedTestPki.CertAndKey;
import org.junit.Assert;
import org.junit.Assume;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;

import java.io.Closeable;
import java.io.IOException;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.net.ServerSocket;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Locale;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;

/**
 * Live end-to-end TLS 1.3 mTLS wire-interoperability test against the REAL Rust
 * coordinator ({@code qdbctl}, a 3-voter cluster) and its {@code C5} {@code WSS /v1/discovery} listener.
 * <p>
 * Enabled when {@code -Dcoordinator.node.bin=/path/to/qdbctl} (or
 * {@code COORDINATOR_NODE_BIN}) is supplied; skipped cleanly via {@link Assume} in standalone
 * {@code java-questdb-client} CI runs where the Rust binary is absent.
 */
public class LiveRustC5DiscoveryInteropTest {

    private static final String ALLOWED_SPIFFE = "spiffe://prod.cluster/ns/qwp/sa/java-c5-interop";
    private static final String AUTH_ID = "11111111-1111-4111-8111-111111111111";
    private static final String CLUSTER = "prod";
    private static final int MAX_BIND_RETRIES = 3;
    private static final String UNBOUND_NS = CoordinatorDiscoveryConfig.UNBOUND_STORAGE_NAMESPACE;
    private static final String WRONG_NS = "sha256:1111111111111111111111111111111111111111111111111111111111111111";

    @Rule
    public final TemporaryFolder tmp = new TemporaryFolder();

    @Test
    public void testLiveInteropWithRealRustC5DiscoveryListener() throws Exception {
        Path bin = locateCoordinatorBinary();
        Assume.assumeTrue("qdbctl binary of the coordinator not configured (pass -Dcoordinator.node.bin=/path/to/qdbctl)",
                bin != null && Files.isExecutable(bin));

        Path root = tmp.newFolder("rust-c5-interop").toPath();
        Path pkiDir = Files.createDirectories(root.resolve("pki"));

        CertAndKey voterCa = ManagedTestPki.createCa("interop-voter-ca");
        CertAndKey serverCa = ManagedTestPki.createCa("interop-server-ca");
        CertAndKey discoveryCa = ManagedTestPki.createCa("interop-discovery-ca");

        Path voterCaPath = voterCa.writeCert(pkiDir, "voter-ca.pem");
        Path serverCaPath = serverCa.writeCert(pkiDir, "server-ca.pem");
        Path discoveryCaPath = discoveryCa.writeCert(pkiDir, "discovery-ca.pem");

        CertAndKey serverLeaf = ManagedTestPki.issueLeaf(
                serverCa,
                "managed-api",
                new String[]{"localhost", "admin.coordinator.test", "compute.coordinator.test", "discovery.coordinator.test"},
                null,
                new String[]{"127.0.0.1"},
                true
        );
        Path serverCertPath = serverLeaf.writeCert(pkiDir, "server.pem");
        Path serverKeyPath = serverLeaf.writeKey(pkiDir, "server.key");

        CertAndKey allowedClient = ManagedTestPki.issueLeaf(
                discoveryCa,
                "java-c5-interop",
                null,
                new String[]{ALLOWED_SPIFFE},
                null
        );
        Path allowedCertPath = allowedClient.writeCert(pkiDir, "client-allowed.pem");
        Path allowedKeyPath = allowedClient.writeKey(pkiDir, "client-allowed.key");

        CertAndKey unauthorizedClient = ManagedTestPki.issueLeaf(
                discoveryCa,
                "java-c5-unauth",
                new String[]{"unauth-sender.managed.test"},
                null,
                null
        );
        Path unauthCertPath = unauthorizedClient.writeCert(pkiDir, "client-unauth.pem");
        Path unauthKeyPath = unauthorizedClient.writeKey(pkiDir, "client-unauth.key");

        // Pre-generate voter PKI material outside the port reservation window so ports stay
        // held until TOMLs are written and are released immediately before spawning voters.
        Path[] voterCerts = new Path[3];
        Path[] voterKeys = new Path[3];
        for (int i = 0; i < 3; i++) {
            int id = i + 1;
            String dns = "voter-" + id + ".local";
            CertAndKey voterLeaf = ManagedTestPki.issueLeaf(
                    voterCa, dns, new String[]{dns}, null, new String[]{"127.0.0.1"}, true
            );
            voterCerts[i] = voterLeaf.writeCert(pkiDir, "voter-" + id + ".pem");
            voterKeys[i] = voterLeaf.writeKey(pkiDir, "voter-" + id + ".key");
        }

        for (int attempt = 0; attempt < MAX_BIND_RETRIES; attempt++) {
            Path attemptDir = Files.createDirectories(root.resolve("attempt-" + attempt));
            Path[] cfgPaths = new Path[3];
            int[] discoveryPorts;
            try (PortReservation reservation = new PortReservation(15)) {
                int[] ports = reservation.ports();
                int[] raftPorts = Arrays.copyOfRange(ports, 0, 3);
                int[] adminPorts = Arrays.copyOfRange(ports, 3, 6);
                int[] computePorts = Arrays.copyOfRange(ports, 6, 9);
                discoveryPorts = Arrays.copyOfRange(ports, 9, 12);
                int[] forwardingPorts = Arrays.copyOfRange(ports, 12, 15);

                for (int i = 0; i < 3; i++) {
                    int id = i + 1;
                    Path dataDir = attemptDir.resolve("voter-" + id + "-data");

                    StringBuilder fwdPeers = new StringBuilder();
                    for (int j = 0; j < 3; j++) {
                        if (j == i) {
                            continue;
                        }
                        int peerId = j + 1;
                        String peerDns = "voter-" + peerId + ".local";
                        fwdPeers.append("\n[managed.forwarding_peers.").append(peerId).append("]\n")
                                .append("addr = \"127.0.0.1:").append(forwardingPorts[j]).append("\"\n")
                                .append("server_name = \"").append(peerDns).append("\"\n")
                                .append("expected_san = \"").append(peerDns).append("\"\n");
                    }

                    String toml = ""
                            + "[voter]\n"
                            + "id = " + id + "\n"
                            + "listen = \"127.0.0.1:" + raftPorts[i] + "\"\n\n"
                            + "[voters.1]\naddr = \"127.0.0.1:" + raftPorts[0] + "\"\nserver_name = \"voter-1.local\"\n\n"
                            + "[voters.2]\naddr = \"127.0.0.1:" + raftPorts[1] + "\"\nserver_name = \"voter-2.local\"\n\n"
                            + "[voters.3]\naddr = \"127.0.0.1:" + raftPorts[2] + "\"\nserver_name = \"voter-3.local\"\n\n"
                            + "[tls]\n"
                            + "ca = \"" + voterCaPath + "\"\n"
                            + "cert = \"" + voterCerts[i] + "\"\n"
                            + "key = \"" + voterKeys[i] + "\"\n\n"
                            + "[storage]\n"
                            + "path = \"" + dataDir + "\"\n\n"
                            + "[admin]\n"
                            + "listen = \"127.0.0.1:" + adminPorts[i] + "\"\n\n"
                            + "[managed]\n"
                            + "authority_id = \"" + AUTH_ID + "\"\n"
                            + "cluster = \"" + CLUSTER + "\"\n"
                            + "storage_namespace = \"" + UNBOUND_NS + "\"\n"
                            + "bootstrap_mode = \"auto\"\n"
                            + "backend = \"s3\"\n"
                            + "enabled = true\n"
                            + "compute_listen = \"127.0.0.1:" + computePorts[i] + "\"\n"
                            + "discovery_listen = \"127.0.0.1:" + discoveryPorts[i] + "\"\n"
                            + "forwarding_listen = \"127.0.0.1:" + forwardingPorts[i] + "\"\n"
                            + "discovery_allowed_sans = [\"" + ALLOWED_SPIFFE + "\"]\n\n"
                            + "[managed.admin_tokens]\n"
                            + "ops-admin = \"interop-admin-token-0123456789abcdef\"\n\n"
                            + "[managed.compute_tls]\n"
                            + "ca = \"" + discoveryCaPath + "\"\n"
                            + "cert = \"" + serverCertPath + "\"\n"
                            + "key = \"" + serverKeyPath + "\"\n\n"
                            + "[managed.discovery_tls]\n"
                            + "ca = \"" + discoveryCaPath + "\"\n"
                            + "cert = \"" + serverCertPath + "\"\n"
                            + "key = \"" + serverKeyPath + "\"\n"
                            + fwdPeers;

                    cfgPaths[i] = attemptDir.resolve("voter-" + id + ".toml");
                    Files.write(cfgPaths[i], toml.getBytes(StandardCharsets.UTF_8));
                }
            }

            Process[] procs = new Process[3];
            Path[] logs = new Path[3];
            try {
                for (int i = 0; i < 3; i++) {
                    logs[i] = attemptDir.resolve("voter-" + (i + 1) + ".log");
                    procs[i] = spawnVoter(bin, i == 0 ? "bootstrap" : "run", cfgPaths[i], logs[i]);
                }

                String addrs = "127.0.0.1:" + discoveryPorts[0]
                        + ",127.0.0.1:" + discoveryPorts[1]
                        + ",127.0.0.1:" + discoveryPorts[2];

                // Unified wss::discovery=... connect string (mTLS mode, identity auto-extracted from single SPIFFE URI SAN!).
                String wssConnect = "wss::discovery=" + addrs
                        + ";discovery_cluster=" + CLUSTER
                        + ";discovery_authority=" + AUTH_ID
                        + ";discovery_tls_roots=" + serverCaPath
                        + ";discovery_tls_cert=" + allowedCertPath
                        + ";discovery_tls_key=" + allowedKeyPath
                        + ";discovery_stale_after_ms=600;";

                try (CoordinatorDiscoveryClient client = ManagedDiscoveryClient.fromConfig(wssConnect)) {
                    Assert.assertEquals(ALLOWED_SPIFFE, client.resolvedIdentity());

                    // 1. Wait for 3-voter OpenRaft quorum via live C5 lookupFresh.
                    LookupResult firstDefinitive = awaitDefinitiveLookup(
                            client,
                            20_000L,
                            procs,
                            logs,
                            attempt < MAX_BIND_RETRIES - 1
                    );
                    Assert.assertTrue("expected coherent NoActive from fresh Rust cluster, got " + firstDefinitive,
                            firstDefinitive.isNoActive());
                    ManagedCursor c1 = firstDefinitive.cursor();
                    Assert.assertEquals(AUTH_ID, c1.authorityId());
                    Assert.assertTrue("Raft term must be >= 1", c1.term() >= 1L);
                    Assert.assertTrue("Raft index must be >= 1", c1.index() >= 1L);
                    Assert.assertTrue("Raft leaderId must be >= 1", c1.leaderId() >= 1L);

                    // 2. Attach live WSS /v1/discovery watch stream against real Rust C5.
                    BlockingQueue<DiscoverySnapshot> watchEvents = new LinkedBlockingQueue<DiscoverySnapshot>();
                    BlockingQueue<ManagedCursor> watchCursors = new LinkedBlockingQueue<ManagedCursor>();
                    try (WatchHandle watch = client.watch(null, new WatchListener() {
                        @Override
                        public void onProjection(ManagedCursor cursor, DiscoverySnapshot snapshot) {
                            watchCursors.offer(cursor);
                            watchEvents.offer(snapshot);
                        }

                        @Override
                        public void onResnapshotRequired(String reason) {
                        }
                    })) {
                        DiscoverySnapshot snap = watchEvents.poll(5, TimeUnit.SECONDS);
                        Assert.assertNotNull("real Rust C5 watch must emit initial snapshot", snap);
                        Assert.assertEquals(PrimaryProjection.Kind.NO_ACTIVE, snap.primary().kind());
                        ManagedCursor snapCursor = watchCursors.poll(1, TimeUnit.SECONDS);
                        Assert.assertNotNull(snapCursor);
                        Assert.assertEquals(AUTH_ID, snapCursor.authorityId());

                        // 3. Unauthorized client SAN is refused by real Rust C5 ACL.
                        String unauthConnect = "wss::discovery=" + addrs
                                + ";discovery_cluster=" + CLUSTER
                                + ";discovery_authority=" + AUTH_ID
                                + ";discovery_tls_roots=" + serverCaPath
                                + ";discovery_tls_cert=" + unauthCertPath
                                + ";discovery_tls_key=" + unauthKeyPath + ";";
                        try (CoordinatorDiscoveryClient unauthClient = ManagedDiscoveryClient.fromConfig(unauthConnect)) {
                            Assert.assertEquals("unauth-sender.managed.test", unauthClient.resolvedIdentity());
                            LookupResult unauthRes = unauthClient.lookupFresh(5_000L);
                            Assert.assertTrue("unauthorized SAN must be Refused by real Rust C5, got " + unauthRes,
                                    unauthRes.isRefused());
                        }

                        // 4. Wrong storage_namespace is refused by real Rust C5 scope verification.
                        try (CoordinatorDiscoveryClient wrongNsClient = ManagedDiscoveryClient.fromConfig(wssConnect, WRONG_NS, null)) {
                            LookupResult wrongNsRes = wrongNsClient.lookupFresh(5_000L);
                            Assert.assertTrue("wrong storage_namespace must be Refused by real Rust C5, got " + wrongNsRes,
                                    wrongNsRes.isRefused());
                        }

                        // 5. Destroy Raft quorum (kill voters 2 & 3) -> live lookupFresh MUST return Unavailable.
                        killProcess(procs[1]);
                        procs[1] = null;
                        killProcess(procs[2]);
                        procs[2] = null;

                        LookupResult duringOutage = awaitUnavailableLookup(client, 15_000L);
                        Assert.assertTrue("quorum loss on real Rust C5 MUST yield Unavailable, got " + duringOutage,
                                duringOutage.isUnavailable());
                    }

                    // 6. Restart voters 2 & 3 -> quorum recovers -> lookupFresh returns monotonic cursor >= c1.
                    //    Write restart logs to separate files so bind-collision detection inspects only restart output.
                    logs[1] = attemptDir.resolve("voter-2-restart.log");
                    logs[2] = attemptDir.resolve("voter-3-restart.log");
                    procs[1] = spawnVoter(bin, "run", cfgPaths[1], logs[1]);
                    procs[2] = spawnVoter(bin, "run", cfgPaths[2], logs[2]);

                    LookupResult recovered = awaitDefinitiveLookup(
                            client,
                            20_000L,
                            procs,
                            logs,
                            attempt < MAX_BIND_RETRIES - 1
                    );
                    Assert.assertTrue("after quorum recovery, lookupFresh must return NoActive, got " + recovered,
                            recovered.isNoActive());
                    ManagedCursor c2 = recovered.cursor();
                    Assert.assertEquals(AUTH_ID, c2.authorityId());
                    Assert.assertTrue("recovered Raft cursor must be monotonic (>= c1)",
                            c2.term() > c1.term() || (c2.term() == c1.term() && c2.index() >= c1.index()));
                }
                return;
            } catch (PortBindCollisionException retry) {
                // Retry with a fresh port reservation after finally kills the partial cluster.
            } finally {
                for (int i = 0; i < procs.length; i++) {
                    killProcess(procs[i]);
                }
            }
        }
        Assert.fail("exhausted " + MAX_BIND_RETRIES + " port bind retry attempts");
    }

    private static LookupResult awaitDefinitiveLookup(
            ManagedDiscoveryClient client,
            long timeoutMs,
            Process[] procs,
            Path[] logs,
            boolean retryOnBindCollision
    ) throws Exception {
        long deadline = System.currentTimeMillis() + timeoutMs;
        LookupResult last = null;
        while (System.currentTimeMillis() < deadline) {
            checkVotersAlive(procs, logs, retryOnBindCollision);
            last = client.lookupFresh(2_000L);
            checkVotersAlive(procs, logs, retryOnBindCollision);
            if (!last.isUnavailable()) {
                return last;
            }
            Thread.sleep(150L);
        }
        Assert.fail(formatVoterDiagnostics("timed out waiting for real Rust C5 quorum; last=" + last, procs, logs));
        return last;
    }

    private static void checkVotersAlive(
            Process[] procs,
            Path[] logs,
            boolean retryOnBindCollision
    ) throws IOException, PortBindCollisionException {
        boolean anyDead = false;
        boolean allDeadWereBindCollisions = true;
        int firstNonBindDeadIdx = -1;
        for (int i = 0; i < procs.length; i++) {
            Process p = procs[i];
            if (p != null && !p.isAlive()) {
                anyDead = true;
                if (!retryOnBindCollision || !hasBindCollision(logs[i])) {
                    allDeadWereBindCollisions = false;
                    if (firstNonBindDeadIdx < 0) {
                        firstNonBindDeadIdx = i;
                    }
                }
            }
        }
        if (!anyDead) {
            return;
        }
        if (allDeadWereBindCollisions) {
            throw new PortBindCollisionException();
        }
        Assert.fail(formatVoterDiagnostics(
                "voter-" + (firstNonBindDeadIdx + 1) + " exited prematurely (exit=" + procs[firstNonBindDeadIdx].exitValue() + ")",
                procs,
                logs
        ));
    }

    private static String formatVoterDiagnostics(String headline, Process[] procs, Path[] logs) throws IOException {
        StringBuilder diag = new StringBuilder(headline);
        for (int i = 0; i < logs.length; i++) {
            if (logs[i] != null && Files.exists(logs[i])) {
                List<String> lines = Files.readAllLines(logs[i], StandardCharsets.UTF_8);
                int start = Math.max(0, lines.size() - 25);
                String status = procs[i] == null ? "null" : (procs[i].isAlive() ? "alive" : "exit=" + procs[i].exitValue());
                diag.append("\n--- ").append(logs[i].getFileName()).append(" (").append(status).append(") ---\n");
                for (int j = start; j < lines.size(); j++) {
                    diag.append(lines.get(j)).append('\n');
                }
            }
        }
        return diag.toString();
    }

    private static boolean hasBindCollision(Path log) throws IOException {
        if (log == null || !Files.exists(log)) {
            return false;
        }
        String content = new String(Files.readAllBytes(log), StandardCharsets.UTF_8).toLowerCase(Locale.ROOT);
        return content.contains("address already in use")
                || content.contains("eaddrinuse")
                || content.contains("only one usage of each socket address");
    }

    private static LookupResult awaitUnavailableLookup(ManagedDiscoveryClient client, long timeoutMs) throws Exception {
        long deadline = System.currentTimeMillis() + timeoutMs;
        LookupResult last = null;
        while (System.currentTimeMillis() < deadline) {
            last = client.lookupFresh(2_500L);
            if (last.isUnavailable()) {
                return last;
            }
            Thread.sleep(150L);
        }
        return last;
    }

    /**
     * Holds {@code n} distinct IPv4 loopback ({@code 127.0.0.1}) ports open simultaneously
     * with {@code SO_REUSEADDR=false} until the caller releases them immediately before
     * spawning child processes that bind those addresses.
     */
    private static final class PortReservation implements Closeable {
        private final int[] ports;
        private final ServerSocket[] sockets;

        private PortReservation(int n) throws IOException {
            this.ports = new int[n];
            this.sockets = new ServerSocket[n];
            InetAddress ipv4Loopback = InetAddress.getByName("127.0.0.1");
            try {
                for (int i = 0; i < n; i++) {
                    ServerSocket ss = new ServerSocket();
                    this.sockets[i] = ss;
                    ss.setReuseAddress(false);
                    ss.bind(new InetSocketAddress(ipv4Loopback, 0), 1);
                    this.ports[i] = ss.getLocalPort();
                }
            } catch (Throwable t) {
                try {
                    close();
                } catch (IOException suppressed) {
                    t.addSuppressed(suppressed);
                }
                if (t instanceof IOException) {
                    throw (IOException) t;
                }
                if (t instanceof RuntimeException) {
                    throw (RuntimeException) t;
                }
                throw (Error) t;
            }
        }

        @Override
        public void close() throws IOException {
            IOException first = null;
            for (int i = 0; i < sockets.length; i++) {
                ServerSocket ss = sockets[i];
                if (ss != null) {
                    try {
                        ss.close();
                    } catch (IOException e) {
                        if (first == null) {
                            first = e;
                        } else {
                            first.addSuppressed(e);
                        }
                    }
                }
            }
            if (first != null) {
                throw first;
            }
        }

        private int[] ports() {
            return ports;
        }
    }

    private static final class PortBindCollisionException extends Exception {
    }

    private static void killProcess(Process p) {
        if (p == null) {
            return;
        }
        try {
            p.destroyForcibly();
            p.waitFor(5, TimeUnit.SECONDS);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }

    private static Path locateCoordinatorBinary() {
        String explicit = System.getProperty("coordinator.node.bin");
        if (explicit != null && !explicit.isEmpty()) {
            return Paths.get(explicit);
        }
        String env = System.getenv("COORDINATOR_NODE_BIN");
        if (env != null && !env.isEmpty()) {
            return Paths.get(env);
        }
        return null;
    }

    private static Process spawnVoter(Path bin, String subcmd, Path cfgPath, Path logPath) throws IOException {
        List<String> cmd = new ArrayList<>();
        cmd.add(bin.toString());
        cmd.add(subcmd);
        cmd.add("--config");
        cmd.add(cfgPath.toString());
        ProcessBuilder pb = new ProcessBuilder(cmd);
        pb.redirectErrorStream(true);
        pb.redirectOutput(ProcessBuilder.Redirect.appendTo(logPath.toFile()));
        return pb.start();
    }
}
