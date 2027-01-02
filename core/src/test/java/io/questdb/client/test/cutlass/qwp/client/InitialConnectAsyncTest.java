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

import io.questdb.client.LineSenderServerException;
import io.questdb.client.Sender;
import io.questdb.client.SenderError;
import io.questdb.client.cutlass.line.LineSenderException;
import io.questdb.client.cutlass.qwp.client.QwpWebSocketSender;
import io.questdb.client.cutlass.qwp.websocket.WebSocketCloseCode;
import io.questdb.client.test.cutlass.qwp.websocket.TestWebSocketServer;
import org.jetbrains.annotations.NotNull;
import org.junit.Assert;
import org.junit.Test;

import java.io.BufferedReader;
import java.io.IOException;
import java.io.InputStreamReader;
import java.io.OutputStream;
import java.net.ServerSocket;
import java.net.Socket;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.nio.charset.StandardCharsets;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.LongSupplier;

/**
 * Behavior of {@code initial_connect_retry=async}: the producer-thread
 * {@code Sender.fromConfig} must return immediately even when no server
 * is reachable; the I/O thread retries connect in the background. Transport
 * failures (unreachable or dropped server) are retried indefinitely
 * (Invariant B: no wall-clock budget give-up) and never stop the producer.
 * But the initial connect has never reached the server, so an endpoint-policy
 * rejection there -- authentication, upgrade or durable-ack capability -- is
 * terminal: with no caller thread left to throw at, it is delivered to the
 * {@code SenderErrorHandler} instead of buffering forever.
 */
public class InitialConnectAsyncTest {

    @Test
    public void testAsyncAuthFailureSurfacesTerminal() throws Exception {
        // Server returns HTTP 401 on every upgrade attempt. A rejection by ENDPOINT
        // POLICY before the sender has ever reached the server is a startup problem,
        // not a transient, so it must reach the caller: an operator with the wrong
        // credentials has to learn that, rather than watch a mute sender buffer into
        // SF until it fills and misreports the cause as "out of space". SYNC/OFF
        // startup reports it by throwing from build(); ASYNC has no caller left to
        // throw at, so it arrives on the SenderErrorHandler instead.
        //
        // Contrast testAsyncNoServerRetriesForeverNoTerminal: a dead port is a
        // TRANSPORT failure -- genuinely transient -- and retries forever even during
        // startup. And once the wire has been up even once, initialization is over
        // and store-and-forward owns the data, so the same 401 becomes a transient to
        // ride out (CursorWebSocketSendLoopForegroundReconnectPolicyTest
        // #testPostStartAuthFailureRetriesUntilCredentialsRecover).
        try (Always401Fixture fixture = new Always401Fixture()) {
            fixture.start();
            int port = fixture.getPort();
            ErrorInbox inbox = new ErrorInbox();
            String cfg = "ws::addr=localhost:" + port
                    + sfDirOpt() + ";initial_connect_retry=async"
                    + ";reconnect_max_duration_millis=200"
                    + ";reconnect_initial_backoff_millis=10"
                    + ";reconnect_max_backoff_millis=50"
                    + ";close_flush_timeout_millis=0;";
            Sender sender = Sender.builder(cfg)
                    .errorHandler(inbox)
                    .build();
            try {
                QwpWebSocketSender wss = (QwpWebSocketSender) sender;
                awaitAtLeastOneConnectAttempt(wss);

                Assert.assertTrue(
                        "an async 401 must surface a terminal to the errorHandler",
                        inbox.await(5, TimeUnit.SECONDS));
                SenderError err = inbox.get();
                Assert.assertNotNull("a SenderError must be delivered for an async 401", err);
                Assert.assertEquals(SenderError.Policy.TERMINAL, err.getAppliedPolicy());
                Assert.assertEquals(SenderError.Category.SECURITY_ERROR, err.getCategory());
                Assert.assertTrue("the terminal must name the upgrade rejection, got: "
                                + err.getServerMessage(),
                        err.getServerMessage().contains("ws-upgrade-failed"));
                Assert.assertFalse("no upgrade has succeeded yet", wss.wasEverConnected());
            } finally {
                closeQuietly(sender);
            }
        }
    }

    @Test
    public void testAsyncAuthFailureLeavesRebuildFactorySetterUsable() throws Exception {
        // Sender.build() installs the rebuild factory after connect(), and in
        // async mode the I/O thread can latch a 401 terminal in between. A
        // latched terminal leaves the sender OPEN with the error armed (the
        // next producer call throws it; close() still runs), so the setter must
        // refuse only a CLOSED sender: refusing a latched one made build()
        // throw and leak whenever that race landed. Same latched-but-open
        // state, reached deterministically, then a direct setter call.
        try (Always401Fixture fixture = new Always401Fixture()) {
            fixture.start();
            int port = fixture.getPort();
            ErrorInbox inbox = new ErrorInbox();
            String cfg = "ws::addr=localhost:" + port
                    + sfDirOpt() + ";initial_connect_retry=async"
                    + ";reconnect_max_duration_millis=200"
                    + ";reconnect_initial_backoff_millis=10"
                    + ";reconnect_max_backoff_millis=50"
                    + ";close_flush_timeout_millis=0;";
            Sender sender = Sender.builder(cfg)
                    .errorHandler(inbox)
                    .build();
            try {
                QwpWebSocketSender wss = (QwpWebSocketSender) sender;
                Assert.assertTrue("an async 401 must surface a terminal to the errorHandler",
                        inbox.await(5, TimeUnit.SECONDS));
                Assert.assertEquals(SenderError.Policy.TERMINAL, inbox.get().getAppliedPolicy());

                LineSenderServerException latched = null;
                try {
                    sender.table("foo").longColumn("v", 1L).atNow();
                    sender.flush();
                } catch (LineSenderServerException e) {
                    latched = e;
                }
                Assert.assertNotNull("the latched terminal must surface on the next producer call; "
                        + "that is what makes this sender latched rather than closed", latched);

                try {
                    wss.setEngineRebuildFactory(() -> {
                        throw new AssertionError("the factory is installed, never invoked, here");
                    });
                } catch (LineSenderException e) {
                    throw new AssertionError("setEngineRebuildFactory must refuse only a closed sender, "
                            + "not one whose I/O thread latched a terminal", e);
                }
            } finally {
                closeQuietly(sender);
            }
        }
    }

    @Test
    public void testAsyncNoServerRetriesForeverNoTerminal() throws Exception {
        // INVARIANT B: an SF sender in async mode pointed at a dead port must
        // NEVER surface a connection-error terminal -- a down server is transient
        // (it may appear; the data is safe in SF), so the I/O thread retries
        // forever. reconnect_max_duration_millis is IGNORED as a give-up deadline:
        // no SenderError lands, the sender stays usable, and wasEverConnected()
        // stays false. This is the TRANSPORT half of the startup contract; the
        // endpoint-POLICY half, which does surface, is
        // testAsyncAuthFailureSurfacesTerminal.
        int port = TestPorts.findUnusedPort();
        ErrorInbox inbox = new ErrorInbox();
        String cfg = "ws::addr=localhost:" + port
                + sfDirOpt() + ";initial_connect_retry=async"
                + ";reconnect_max_duration_millis=200"
                + ";reconnect_initial_backoff_millis=10"
                + ";reconnect_max_backoff_millis=50"
                + ";close_flush_timeout_millis=0;";
        Sender sender = Sender.builder(cfg)
                .errorHandler(inbox)
                .build();
        try {
            // Observe well past the (ignored) 200ms budget: no terminal lands.
            Assert.assertFalse(
                    "async SF sender must NOT surface a connection-error terminal "
                            + "(Invariant B: retries forever past the budget)",
                    inbox.await(1500, TimeUnit.MILLISECONDS));
            Assert.assertNull("no SenderError may be delivered for a down server", inbox.get());
            // Sender stays usable -- producer keeps appending to SF.
            sender.table("foo").longColumn("v", 1L).atNow();
            sender.flush();
            Assert.assertFalse(
                    "wasEverConnected() stays false while no server is reachable",
                    ((QwpWebSocketSender) sender).wasEverConnected());
            // LIVENESS: no-terminal-in-window alone cannot distinguish
            // "retries forever" from "gave up silently" -- an I/O thread
            // that exits without latching a terminal also delivers nothing,
            // and the flush above lands in SF regardless of wire liveness.
            // The retry loop bumps getTotalReconnectAttempts() on every
            // iteration, so the counter advancing NOW -- long past the
            // (ignored) 200ms budget -- proves the loop is still running.
            awaitReconnectAttemptsAdvance((QwpWebSocketSender) sender);
        } finally {
            sender.close();
        }
    }

    @Test
    public void testAsyncDeliversBufferedRowsWhenServerArrivesLate() throws Exception {
        // Sender opens before the server is listening. Frames are
        // appended to the cursor SF engine on the producer thread. The
        // I/O thread retries connect in the background; once the server
        // comes up, the buffered frame is sent and ACKed.
        AckHandler handler = new AckHandler();
        try (TestWebSocketServer server = new TestWebSocketServer(handler)) {
            int port = server.getPort();
            String cfg = "ws::addr=localhost:" + port
                    + sfDirOpt() + ";initial_connect_retry=async"
                    + ";reconnect_max_duration_millis=10000"
                    + ";reconnect_initial_backoff_millis=20"
                    + ";reconnect_max_backoff_millis=200"
                    + ";close_flush_timeout_millis=2000;";
            // fromConfig/flush/setup failures must fail the test -- only
            // close() teardown noise is tolerated (see closeQuietly).
            Sender sender = Sender.fromConfig(cfg);
            try {
                QwpWebSocketSender wss = (QwpWebSocketSender) sender;
                // wasEverConnected starts false in async mode — the I/O
                // thread has not yet completed an upgrade.
                Assert.assertFalse(
                        "wasEverConnected() must be false before the I/O thread connects",
                        ((QwpWebSocketSender) sender).wasEverConnected());

                // Append before the server exists.
                sender.table("foo").longColumn("v", 42L).atNow();
                sender.flush();

                // Server starts AFTER the producer has published AND after
                // the I/O thread has registered at least one failed connect
                // attempt — that's what makes "server arrives late" the
                // scenario under test rather than "server is already up".
                awaitAtLeastOneConnectAttempt(wss);
                server.start();
                Assert.assertTrue(server.awaitStart(5, java.util.concurrent.TimeUnit.SECONDS));

                // Wait up to 5s for the buffered frame to land + ACK.
                Assert.assertTrue(
                        "buffered frame must be delivered once server is up",
                        handler.awaitFirstAck(5, TimeUnit.SECONDS));
                // Once the I/O thread completes its upgrade, the sticky
                // flag flips to true.
                Assert.assertTrue(
                        "wasEverConnected() must flip to true after the I/O thread connects",
                        ((QwpWebSocketSender) sender).wasEverConnected());
            } finally {
                closeQuietly(sender);
            }
        }
    }

    @Test
    public void testAsyncMetricsDistinguishInitialSendFromReconnectReplay() throws Exception {
        ReplayMetricsHandler handler = new ReplayMetricsHandler();
        try (TestWebSocketServer server = new TestWebSocketServer(handler)) {
            String cfg = "ws::addr=localhost:" + server.getPort()
                    + sfDirOpt() + ";initial_connect_retry=async"
                    + ";reconnect_initial_backoff_millis=20"
                    + ";reconnect_max_backoff_millis=200"
                    + ";close_flush_timeout_millis=2000;";
            Sender sender = Sender.fromConfig(cfg);
            try {
                QwpWebSocketSender wss = (QwpWebSocketSender) sender;
                handler.bind(wss, server);

                // Publish before the server starts accepting. The frame has
                // never been on any wire, so its eventual first delivery must
                // increase sent, but not replayed.
                sender.table("foo").longColumn("v", 1L).atNow();
                sender.flush();
                awaitAtLeastOneConnectAttempt(wss);
                Assert.assertEquals("the server must not handshake before start", 0, server.handshakeCount());

                server.start();
                Assert.assertTrue(server.awaitStart(5, TimeUnit.SECONDS));
                Assert.assertTrue("the initial frame must be ACKed",
                        handler.awaitInitialAck(5, TimeUnit.SECONDS));
                awaitMetricAtLeast("initial ACK", wss::getTotalAcks, 1L);
                Assert.assertEquals("exactly one frame must be sent initially",
                        1L, wss.getTotalFramesSent());
                long replayedAfterInitialDelivery = wss.getTotalFramesReplayed();

                // The second frame reaches the established connection, but the
                // fixture closes that connection without ACKing it. It must then
                // arrive again on a genuinely new connection and count once as
                // replayed.
                sender.table("foo").longColumn("v", 2L).atNow();
                sender.flush();
                Assert.assertTrue("the fixture must close after the unacked frame",
                        handler.awaitDisconnect(5, TimeUnit.SECONDS));
                Assert.assertTrue("the reconnect must reach the gated server",
                        server.awaitRoleReject(5, TimeUnit.SECONDS));

                // Publish another frame while reconnect is blocked at a role
                // reject, then reopen the gate. This frame has never been sent
                // and must not inflate the replay counter after reconnect.
                sender.table("foo").longColumn("v", 3L).atNow();
                sender.flush();
                server.setRejectWithRole(null);

                Assert.assertTrue("the unacked frame must be replayed",
                        handler.awaitReplay(5, TimeUnit.SECONDS));
                Assert.assertTrue("the outage-queued frame must be delivered",
                        handler.awaitOutageQueuedDelivery(5, TimeUnit.SECONDS));
                awaitMetricAtLeast("replayed frame", wss::getTotalFramesReplayed, 1L);
                awaitMetricAtLeast("post-reconnect ACKs", wss::getTotalAcks, 3L);

                Assert.assertTrue("replay must arrive on a new WebSocket connection",
                        handler.wasReplayOnNewConnection());
                Assert.assertTrue("the server must observe a reconnect",
                        server.handshakeCount() >= 2);
                Assert.assertEquals("initial delivery is not a replay",
                        0L, replayedAfterInitialDelivery);
                Assert.assertEquals("three first sends plus one genuine resend",
                        4L, wss.getTotalFramesSent());
                Assert.assertEquals("only the genuine resend is replayed",
                        1L, wss.getTotalFramesReplayed());
            } finally {
                closeQuietly(sender);
            }
        }
    }

    @Test
    public void testAsyncReturnsImmediatelyWithNoServer() {
        // No server. With async mode, fromConfig must return fast — the
        // I/O thread will keep retrying in the background until cap, but
        // the producer is unblocked. A 60s cap would normally hang
        // anything that waited on connect; we assert a sub-second
        // construction time.
        int port = TestPorts.findUnusedPort();
        long t0 = System.nanoTime();
        String cfg = "ws::addr=localhost:" + port
                + sfDirOpt() + ";initial_connect_retry=async"
                + ";reconnect_max_duration_millis=60000"
                + ";reconnect_initial_backoff_millis=10"
                + ";reconnect_max_backoff_millis=50"
                + ";close_flush_timeout_millis=0;";
        try (Sender sender = Sender.fromConfig(cfg)) {
            long elapsedMs = (System.nanoTime() - t0) / 1_000_000L;
            Assert.assertTrue(
                    "fromConfig must return immediately in async mode (took " + elapsedMs + "ms)",
                    elapsedMs < 2_000L);
            // Producer-thread API works without a live wire — frames
            // accumulate on the cursor SF engine while the I/O thread
            // is still trying to connect.
            sender.table("foo").longColumn("v", 1L).atNow();
            sender.flush();
        }
    }

    @Test
    public void testConnectionLostRetriesForeverNoTerminal() throws Exception {
        // INVARIANT B: after a successful connect, if the server drops, the
        // mid-stream reconnect must retry FOREVER -- it must NEVER surface a
        // connection-lost terminal on a wall-clock budget. The rows are safe in
        // SF and the server may return, so reconnect_max_duration_millis is
        // ignored as a give-up deadline. wasEverConnected() stays true.
        AckHandler handler = new AckHandler();
        try (TestWebSocketServer server = new TestWebSocketServer(handler)) {
            int port = server.getPort();
            server.start();
            Assert.assertTrue(server.awaitStart(5, java.util.concurrent.TimeUnit.SECONDS));

            ErrorInbox inbox = new ErrorInbox();
            String cfg = "ws::addr=localhost:" + port
                    + ";reconnect_max_duration_millis=200"
                    + ";reconnect_initial_backoff_millis=10"
                    + ";reconnect_max_backoff_millis=50"
                    + ";close_flush_timeout_millis=0;";
            Sender sender = Sender.builder(cfg)
                    .errorHandler(inbox)
                    .build();
            try {
                // Confirm we connected and got an ACK.
                sender.table("foo").longColumn("v", 1L).atNow();
                sender.flush();
                Assert.assertTrue("expected at least one ACK before tearing down server",
                        handler.awaitFirstAck(5, TimeUnit.SECONDS));
                Assert.assertTrue(
                        "wasEverConnected() must be true after a successful connect",
                        ((QwpWebSocketSender) sender).wasEverConnected());

                // Tear the server down. The I/O loop discovers the disconnect and
                // enters reconnect -- which must retry forever, NOT surface a
                // terminal on the (ignored) 200ms budget.
                server.close();
                Assert.assertFalse(
                        "mid-stream reconnect must NOT surface a connection-lost terminal "
                                + "(Invariant B: retries forever past the budget)",
                        inbox.await(1500, TimeUnit.MILLISECONDS));
                Assert.assertNull("no terminal may be delivered on a transient outage", inbox.get());
                Assert.assertTrue(
                        "wasEverConnected() must remain true after the outage",
                        ((QwpWebSocketSender) sender).wasEverConnected());
                // LIVENESS: same discriminator as the async-init test above.
                // The mid-stream reconnect loop must still be making connect
                // attempts long past the (ignored) 200ms budget -- not merely
                // failing to report that it stopped.
                awaitReconnectAttemptsAdvance((QwpWebSocketSender) sender);
            } finally {
                // closeQuietly (not a bare close()) so a close-path exception
                // cannot replace a pending AssertionError from the contract
                // assertions above and mask a genuine failure.
                closeQuietly(sender);
            }
        }
    }

    @Test
    public void testWasEverConnectedTrueImmediatelyInSyncMode() throws Exception {
        // Default (OFF) and SYNC modes both connect on the user thread
        // before fromConfig returns. wasEverConnected() must therefore
        // already be true the instant the sender becomes visible to the
        // caller — there is no observable "never connected" window in
        // those modes.
        try (TestWebSocketServer server = new TestWebSocketServer(new AckHandler())) {
            int port = server.getPort();
            server.start();
            Assert.assertTrue(server.awaitStart(5, java.util.concurrent.TimeUnit.SECONDS));
            String cfg = "ws::addr=localhost:" + port
                    + ";close_flush_timeout_millis=0;";
            Sender sender = Sender.fromConfig(cfg);
            try {
                Assert.assertTrue(
                        "wasEverConnected() must be true immediately in OFF/SYNC mode",
                        ((QwpWebSocketSender) sender).wasEverConnected());
            } finally {
                closeQuietly(sender);
            }
        }
    }

    /**
     * Spins on {@link QwpWebSocketSender#getTotalReconnectAttempts()} until
     * the I/O thread has logged at least one connect attempt. The
     * connectLoop bumps that counter on every iteration of the retry loop —
     * including the async-initial-connect path — so seeing it advance is a
     * deterministic signal that the I/O thread has tried (and so far failed)
     * to reach a server.
     */
    private static void awaitAtLeastOneConnectAttempt(QwpWebSocketSender wss) {
        long deadlineNanos = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
        while (wss.getTotalReconnectAttempts() < 1L) {
            if (System.nanoTime() > deadlineNanos) {
                throw new AssertionError(
                        "I/O thread did not log a connect attempt within 5s");
            }
            io.questdb.client.std.Compat.onSpinWait();
        }
    }

    /**
     * Proves the I/O thread's retry loop is still ALIVE rather than merely
     * quiet: snapshots {@link QwpWebSocketSender#getTotalReconnectAttempts()}
     * and spins until it advances past the snapshot. Callers invoke this
     * after the (ignored) reconnect budget has already elapsed, so a stuck
     * counter means the loop gave up silently -- exactly the Invariant B
     * regression a no-terminal-in-window assertion cannot see. A plain
     * {@code attempts >= 1} check would NOT discriminate: attempts made
     * before the budget expired would satisfy it even if the loop then
     * exited.
     */
    private static void awaitMetricAtLeast(String label, LongSupplier metric, long expected) {
        long deadlineNanos = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
        while (metric.getAsLong() < expected) {
            if (System.nanoTime() > deadlineNanos) {
                throw new AssertionError(label + " did not reach " + expected
                        + " within 5s; current=" + metric.getAsLong());
            }
            io.questdb.client.std.Compat.onSpinWait();
        }
    }

    private static void awaitReconnectAttemptsAdvance(QwpWebSocketSender wss) {
        long snapshot = wss.getTotalReconnectAttempts();
        long deadlineNanos = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
        while (wss.getTotalReconnectAttempts() <= snapshot) {
            if (System.nanoTime() > deadlineNanos) {
                throw new AssertionError(
                        "Invariant B violation: reconnect attempts stuck at "
                                + snapshot + " for 5s past the budget -- the I/O "
                                + "thread stopped retrying without surfacing a terminal");
            }
            io.questdb.client.std.Compat.onSpinWait();
        }
    }

    /**
     * Closes the sender, tolerating close-path teardown noise only. Used
     * instead of a broad {@code catch (Exception ignored)} around a whole
     * test body, which would swallow fromConfig/flush/setup failures and
     * let the contract assertions pass vacuously.
     */
    private static void closeQuietly(Sender sender) {
        try {
            sender.close();
        } catch (Exception ignored) {
            // close() teardown noise only
        }
    }

    /**
     * Returns a unique temp sf_dir snippet for embedding in a config
     * string. The builder does NOT require sf_dir for any
     * initial_connect_retry mode — without it the sender builds in
     * memory mode and buffers rows in the in-RAM cursor ring. These
     * tests set an sf_dir so the rows accumulated before the first
     * successful connect are disk-backed (the durable SF path).
     */
    private static String sfDirOpt() {
        String dir = java.nio.file.Paths.get(
                System.getProperty("java.io.tmpdir"),
                "qdb-async-" + System.nanoTime()).toString();
        return ";sf_dir=" + dir;
    }

    /**
     * Acks every binary frame so the sender's flush completes. Latches the
     * first ACK so tests can await it deterministically instead of polling
     * {@code totalAcked} with sleeps.
     */
    private static class AckHandler implements TestWebSocketServer.WebSocketServerHandler {
        final AtomicLong totalAcked = new AtomicLong();
        private final CountDownLatch firstAck = new CountDownLatch(1);
        private final AtomicLong nextSeq = new AtomicLong(0);

        boolean awaitFirstAck(long timeout, TimeUnit unit) throws InterruptedException {
            return firstAck.await(timeout, unit);
        }

        @Override
        public void onBinaryMessage(TestWebSocketServer.ClientHandler client, byte[] data) {
            try {
                long seq = nextSeq.getAndIncrement();
                client.sendBinary(buildAck(seq));
                totalAcked.incrementAndGet();
                firstAck.countDown();
            } catch (IOException e) {
                throw new RuntimeException(e);
            }
        }

        static byte[] buildAck(long seq) {
            byte[] buf = new byte[1 + 8 + 2];
            ByteBuffer bb = ByteBuffer.wrap(buf).order(ByteOrder.LITTLE_ENDIAN);
            bb.put((byte) 0x00); // STATUS_OK
            bb.putLong(seq);
            bb.putShort((short) 0);
            return buf;
        }
    }

    /**
     * Bridges the {@link Sender}'s async {@code errorHandler} callback to a
     * {@link CountDownLatch} so tests can block deterministically until the
     * first error lands, instead of polling an {@link AtomicReference} via
     * {@code Thread.sleep}. The reference is preserved for the assertions
     * that inspect the error's category/policy/message.
     */
    private static class ErrorInbox implements io.questdb.client.SenderErrorHandler {
        private final CountDownLatch latch = new CountDownLatch(1);
        private final AtomicReference<SenderError> ref = new AtomicReference<>();

        boolean await(long timeout, TimeUnit unit) throws InterruptedException {
            return latch.await(timeout, unit);
        }

        SenderError get() {
            return ref.get();
        }

        @Override
        public void onError(@NotNull SenderError err) {
            if (ref.compareAndSet(null, err)) {
                latch.countDown();
            }
        }
    }

    private static class ReplayMetricsHandler implements TestWebSocketServer.WebSocketServerHandler {
        private final CountDownLatch disconnect = new CountDownLatch(1);
        private final CountDownLatch initialAck = new CountDownLatch(1);
        private final CountDownLatch outageQueuedDelivery = new CountDownLatch(1);
        private final AtomicLong received = new AtomicLong();
        private final CountDownLatch replay = new CountDownLatch(1);
        private final AtomicBoolean replayOnNewConnection = new AtomicBoolean();
        private TestWebSocketServer.ClientHandler initialClient;
        private volatile TestWebSocketServer server;
        private volatile QwpWebSocketSender sender;

        boolean awaitDisconnect(long timeout, TimeUnit unit) throws InterruptedException {
            return disconnect.await(timeout, unit);
        }

        boolean awaitInitialAck(long timeout, TimeUnit unit) throws InterruptedException {
            return initialAck.await(timeout, unit);
        }

        boolean awaitOutageQueuedDelivery(long timeout, TimeUnit unit) throws InterruptedException {
            return outageQueuedDelivery.await(timeout, unit);
        }

        boolean awaitReplay(long timeout, TimeUnit unit) throws InterruptedException {
            return replay.await(timeout, unit);
        }

        void bind(QwpWebSocketSender sender, TestWebSocketServer server) {
            this.sender = sender;
            this.server = server;
        }

        @Override
        public void onBinaryMessage(TestWebSocketServer.ClientHandler client, byte[] data) {
            long ordinal = received.incrementAndGet();
            try {
                if (ordinal == 1L) {
                    initialClient = client;
                    client.sendBinary(AckHandler.buildAck(0L));
                    initialAck.countDown();
                } else if (ordinal == 2L) {
                    // Receipt alone can race the sender's post-send metric
                    // increments. Wait until sendBinary returned before closing,
                    // proving this frame completed a send and must be replayed.
                    awaitSentFrames(2L);
                    server.setRejectWithRole("REPLICA");
                    client.sendClose(WebSocketCloseCode.GOING_AWAY, "test reconnect");
                    disconnect.countDown();
                } else if (ordinal == 3L) {
                    replayOnNewConnection.set(client != initialClient);
                    client.sendBinary(AckHandler.buildAck(0L));
                    replay.countDown();
                } else if (ordinal == 4L) {
                    client.sendBinary(AckHandler.buildAck(1L));
                    outageQueuedDelivery.countDown();
                }
            } catch (IOException e) {
                throw new RuntimeException(e);
            }
        }

        boolean wasReplayOnNewConnection() {
            return replayOnNewConnection.get();
        }

        private void awaitSentFrames(long expected) {
            long deadlineNanos = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
            while (sender.getTotalFramesSent() < expected) {
                if (System.nanoTime() > deadlineNanos) {
                    throw new AssertionError("sent-frame metric did not reach " + expected
                            + " before disconnect; current=" + sender.getTotalFramesSent());
                }
                io.questdb.client.std.Compat.onSpinWait();
            }
        }
    }

    /**
     * Raw-socket fixture: every accepted connection responds with HTTP
     * 401 Unauthorized and closes. Used to prove that the async-init I/O
     * thread keeps retrying an endpoint-policy failure without terminalizing
     * the producer.
     */
    private static class Always401Fixture implements AutoCloseable {
        private final java.util.List<Thread> handlerThreads = new java.util.concurrent.CopyOnWriteArrayList<>();
        private final java.util.List<Socket> openSockets = new java.util.concurrent.CopyOnWriteArrayList<>();
        private final ServerSocket serverSocket;
        private volatile Thread acceptThread;
        private volatile boolean running;

        Always401Fixture() throws IOException {
            // Bind the listener up front on an OS-assigned IPv4 loopback port and
            // hold it for the fixture's lifetime; read it back via getPort().
            // Owning the port from allocation to teardown avoids the bind race
            // a pre-selected port would carry.
            this.serverSocket = TestPorts.openEphemeralLoopbackServerSocket();
        }

        int getPort() {
            return serverSocket.getLocalPort();
        }

        @Override
        public void close() {
            running = false;
            try {
                serverSocket.close();
            } catch (IOException ignored) {
                // best-effort
            }
            TestWebSocketServer.joinUninterruptibly(acceptThread, 5_000L);
            for (Socket s : openSockets) {
                try {
                    s.close();
                } catch (IOException ignored) {
                    // best-effort
                }
            }
            for (Thread t : handlerThreads) {
                t.interrupt();
            }
            for (Thread t : handlerThreads) {
                TestWebSocketServer.joinUninterruptibly(t, 5_000L);
            }
        }

        private void acceptLoop() {
            try {
                while (running) {
                    Socket s;
                    try {
                        s = serverSocket.accept();
                    } catch (IOException e) {
                        if (!running) return;
                        throw e;
                    }
                    if (!running) {
                        try {
                            s.close();
                        } catch (IOException ignored) {
                        }
                        return;
                    }
                    openSockets.add(s);
                    Thread t = new Thread(() -> handleClient(s),
                            "always401-fixture-client");
                    t.setDaemon(true);
                    handlerThreads.add(t);
                    t.start();
                }
            } catch (Throwable ignored) {
                // best-effort fixture
            }
        }

        private void handleClient(Socket s) {
            try {
                BufferedReader in = new BufferedReader(new InputStreamReader(
                        s.getInputStream(), StandardCharsets.US_ASCII));
                OutputStream out = s.getOutputStream();
                // Drain request headers up to blank line.
                in.readLine();
                String line;
                while ((line = in.readLine()) != null && !line.isEmpty()) {
                    // discard
                }
                String resp = "HTTP/1.1 401 Unauthorized\r\n"
                        + "Content-Length: 0\r\n"
                        + "Connection: close\r\n\r\n";
                out.write(resp.getBytes(StandardCharsets.US_ASCII));
                out.flush();
                s.close();
            } catch (Exception ignored) {
                // best-effort
            }
        }

        void start() {
            running = true;
            acceptThread = new Thread(this::acceptLoop, "always401-fixture-accept");
            acceptThread.setDaemon(true);
            acceptThread.start();
        }
    }
}
