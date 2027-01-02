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

import io.questdb.client.cutlass.qwp.client.QwpEgressMsgKind;
import io.questdb.client.cutlass.qwp.client.QwpQueryClient;
import io.questdb.client.cutlass.qwp.client.QwpQueryOptions;
import io.questdb.client.cutlass.qwp.client.WebSocketResponse;
import io.questdb.client.test.tools.TestUtils;
import org.junit.Assert;
import org.junit.Test;

import java.util.Collections;
import java.util.Random;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;

/**
 * Regression tests for failover deadline arithmetic in {@link QwpQueryClient}
 * (issue #168): negative {@code System.nanoTime()} origins, signed wraparound
 * across {@link Long#MAX_VALUE}, disabled duration cap
 * ({@code failover_max_duration_ms=0}), saturated {@code Long.MAX_VALUE}
 * budgets, and backward clock skew.
 */
public class QwpQueryClientFailoverDeadlineTest {
    private static final int ALL_CAPABILITIES = QwpEgressMsgKind.CAP_QUERY_FLAGS | QwpEgressMsgKind.CAP_QUERY_DETAILS;
    private static final String ATTEMPT_ONE_EXHAUSTED_PREFIX =
            "transport failure after 1 execute attempt (0 failover reconnects); last error: ";
    private static final String ATTEMPT_TWO_EXHAUSTED_PREFIX =
            "transport failure after 2 execute attempts (1 failover reconnect); last error: ";
    private static final QwpQueryOptions OPTIONS = new QwpQueryOptions().countRows(true).stats(true).errorPosition(true);
    private static final String SQL = "SELECT x FROM t";

    @Test(timeout = 30_000)
    public void testBackoffDelayClampedToRemainingNanosAcrossWraparound() throws Exception {
        long wrapStart = Long.MAX_VALUE - 500_000_000L;
        // 500_000 ns (< 1 ms) remaining after crossing Long.MAX_VALUE clamps delay to 0 ms,
        // skipping Thread.sleep and proceeding to attempt 2.
        assertBackoffClampProbe(wrapStart, 1_000L, 999_500_000L, 100L, false);
        // 2_000_000 ns (>= 1 ms) remaining after crossing Long.MAX_VALUE keeps delay > 0 ms,
        // entering Thread.sleep (bracketing the 1 ms truncation boundary against the sub-ms case).
        assertBackoffClampProbe(wrapStart, 1_000L, 998_000_000L, 100L, true);
    }

    @Test(timeout = 30_000)
    public void testCumulativeDurationExpiresAcrossMultipleAttempts() throws Exception {
        long wrapStart = Long.MAX_VALUE - 500_000_000L;
        // Pre-cleanup expiry on attempt 2: attempt 1 consumes 3 s (< 5 s), attempt 2 adds 2 s
        // (cumulative 5 s >= 5 s) and aborts pre-cleanup without running cleanupFailedConnect().
        assertMultiAttemptExpiry(wrapStart, 5_000L, 3_000_000_000L, 2_000_000_000L, 0L, false);
        // Post-cleanup expiry on attempt 2: attempt 1 consumes 3 s, attempt 2 adds 1 s before
        // cleanup (4 s < 5 s) and 1 s during cleanup (cumulative 5 s >= 5 s), aborting post-cleanup.
        assertMultiAttemptExpiry(wrapStart, 5_000L, 3_000_000_000L, 1_000_000_000L, 1_000_000_000L, true);
    }

    @Test(timeout = 30_000)
    public void testDisabledDurationAllowsFailoverWithNegativeNanoTimeAndBackoff() throws Exception {
        // Both config-string and programmatic failover_max_duration_ms=0 must succeed across
        // negative nanoTime origins without reading the clock or tripping a Long.MAX_VALUE sentinel.
        // -2L with backoff=0 hits the pre-cleanup sentinel overflow; -1L with backoff=50 hits the
        // post-cleanup sentinel overflow (Long.MAX_VALUE - (-1L) == Long.MIN_VALUE <= 0L).
        assertDisabledDurationSucceeds(-10_000_000_000L, 50L, false);
        assertDisabledDurationSucceeds(Long.MIN_VALUE, 50L, true);
        assertDisabledDurationSucceeds(-2L, 0L, false);
        assertDisabledDurationSucceeds(-1L, 50L, false);

        // With failover_max_duration_ms=0 and positive backoff delay under negative nanoTime,
        // the backoff path must sleep rather than aborting as expired or clamping delay to 0.
        TestUtils.assertMemoryLeak(() -> {
            AtomicLong clockReads = new AtomicLong();
            try (QwpEgressMockServer server = new QwpEgressMockServer(ALL_CAPABILITIES, dropFirstQuery());
                 QwpQueryClient client = QwpQueryClient.fromConfig("ws::addr=" + server.getAddress()
                         + ";auth_timeout_ms=2000;failover_max_duration_ms=0"
                         + ";failover_backoff_initial_ms=500;failover_backoff_max_ms=500;")) {
                client.connect();
                client.setFailoverNanoClockForTest(() -> {
                    clockReads.incrementAndGet();
                    return -10_000_000_000L;
                });
                client.setFailoverRandomForTest(new FixedRandom(100L));
                client.setAfterFailoverCleanupHookForTest(() -> Thread.currentThread().interrupt());
                RecordingQueryHandler handler = new RecordingQueryHandler();
                try {
                    client.execute(SQL, handler, OPTIONS);
                    Assert.assertTrue("execute() must restore the interrupt", Thread.interrupted());
                } finally {
                    Thread.interrupted();
                }
                handler.assertOnlyError();
                Assert.assertEquals(WebSocketResponse.STATUS_INTERNAL_ERROR, handler.errorStatus);
                Assert.assertEquals(QwpEgressMsgKind.NO_ERROR_POSITION, handler.errorPosition);
                Assert.assertTrue(
                        handler.errorMessage,
                        handler.errorMessage.startsWith("failover interrupted while backing off after attempt 1; last error: ")
                );
                Assert.assertEquals(1, server.handshakeCount());
                Assert.assertEquals("disabled duration cap must not read failover clock", 0L, clockReads.get());
                server.assertNoFailure();
            }
        });
    }

    @Test
    public void testFailoverRemainingNanosAcrossOriginsAndBoundaries() {
        long[] origins = {
                0L,
                1_000_000_000L,
                -1L,
                -5_000_000_000L,
                Long.MIN_VALUE,
                Long.MIN_VALUE + 1L,
                Long.MAX_VALUE - 500_000_000L,
                Long.MAX_VALUE - 1L,
                Long.MAX_VALUE
        };
        long[] durations = {
                1L,
                1_000_000L,
                2_000_000_000L,
                30_000_000_000L,
                Long.MAX_VALUE - 1L,
                Long.MAX_VALUE
        };
        for (long origin : origins) {
            for (long duration : durations) {
                Assert.assertEquals(duration, QwpQueryClient.failoverRemainingNanosForTest(origin, duration, origin));
                Assert.assertEquals(0L, QwpQueryClient.failoverRemainingNanosForTest(origin, duration, origin + duration));
                if (duration > 1L) {
                    Assert.assertEquals(duration - 1L, QwpQueryClient.failoverRemainingNanosForTest(origin, duration, origin + 1L));
                    Assert.assertEquals(1L, QwpQueryClient.failoverRemainingNanosForTest(origin, duration, origin + duration - 1L));
                }
                if (duration < Long.MAX_VALUE) {
                    Assert.assertEquals(0L, QwpQueryClient.failoverRemainingNanosForTest(origin, duration, origin + duration + 1L));
                }
                // Backward clock skew must preserve full duration without overflowing Long.MAX_VALUE
                Assert.assertEquals(duration, QwpQueryClient.failoverRemainingNanosForTest(origin, duration, origin - 1L));
                Assert.assertEquals(duration, QwpQueryClient.failoverRemainingNanosForTest(origin, duration, origin - 1_000_000_000L));
            }
            // Non-positive durations always report expired
            Assert.assertEquals(0L, QwpQueryClient.failoverRemainingNanosForTest(origin, 0L, origin));
            Assert.assertEquals(0L, QwpQueryClient.failoverRemainingNanosForTest(origin, -1L, origin));
            Assert.assertEquals(0L, QwpQueryClient.failoverRemainingNanosForTest(origin, Long.MIN_VALUE, origin));
        }

        // Explicit negative-to-positive zero crossing and Long.MAX_VALUE -> Long.MIN_VALUE wraparound
        long wrapOrigin = Long.MAX_VALUE - 500_000_000L;
        long wrappedNow = wrapOrigin + 600_000_000L;
        Assert.assertTrue("wrappedNow must cross into negative values", wrappedNow < 0L);
        Assert.assertEquals(
                1_400_000_000L,
                QwpQueryClient.failoverRemainingNanosForTest(wrapOrigin, 2_000_000_000L, wrappedNow)
        );
        Assert.assertEquals(
                999_999L,
                QwpQueryClient.failoverRemainingNanosForTest(-1L, 1_000_000L, 0L)
        );
    }

    @Test(timeout = 30_000)
    public void testNegativeNanoTimeOriginHonorsPositiveDurationAndExpiry() throws Exception {
        long origin = -10_000_000_000L;
        assertExecuteWithClock(origin, 5_000L, 50L, 2_000_000_000L, false, true);
        assertExecuteWithClock(origin, 5_000L, 50L, 2_000_000_000L, true, true);
        assertExecuteWithClock(origin, 5_000L, 50L, 5_000_000_000L, false, false);
        assertExecuteWithClock(origin, 5_000L, 50L, 5_000_000_000L, true, false);
    }

    @Test(timeout = 30_000)
    public void testPostCleanupExpiryAbortsWithAndWithoutBackoffAcrossWraparound() throws Exception {
        long wrapStart = Long.MAX_VALUE - 500_000_000L;
        assertPostCleanupExpiry(wrapStart, 5_000L, 50L, 600_000_000L, 4_400_000_000L);
        assertPostCleanupExpiry(wrapStart, 5_000L, 0L, 600_000_000L, 4_400_000_000L);
    }

    @Test(timeout = 30_000)
    public void testSaturatedMaxDurationMsHandlesWraparoundAndBackwardSkew() throws Exception {
        // Long.MAX_VALUE ms saturates TimeUnit.MILLISECONDS.toNanos to Long.MAX_VALUE.
        assertExecuteWithClock(Long.MAX_VALUE - 100_000_000L, Long.MAX_VALUE, 50L, 500_000_000L, false, true);
        assertExecuteWithClock(-1_000_000_000L, Long.MAX_VALUE, 50L, -500_000L, true, true);
    }

    @Test
    public void testSetFailoverNanoClockForTestRejectsNull() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            try (QwpQueryClient client = QwpQueryClient.fromConfig("ws::addr=localhost:9000;")) {
                try {
                    client.setFailoverNanoClockForTest(null);
                    Assert.fail("expected IllegalArgumentException for null nanoClock");
                } catch (IllegalArgumentException e) {
                    Assert.assertEquals("nanoClock cannot be null", e.getMessage());
                }
            }
        });
    }

    @Test(timeout = 30_000)
    public void testWraparoundAcrossLongMaxValueContinuesBeforeExpiryAndExpiresAfter() throws Exception {
        long wrapStart = Long.MAX_VALUE - 500_000_000L;
        // 600 ms elapsed crosses Long.MAX_VALUE into negative values while 4_400 ms remain.
        assertExecuteWithClock(wrapStart, 5_000L, 50L, 600_000_000L, false, true);
        // 5_000 ms elapsed across wraparound reaches exact expiry.
        assertExecuteWithClock(wrapStart, 5_000L, 50L, 5_000_000_000L, false, false);
    }

    private static byte[][] answer(QwpEgressFrames.QueryRequest r) {
        QwpEgressFrames.Body end = QwpEgressFrames.resultEnd(r.requestId, 0, 1);
        if (r.has(QwpEgressMsgKind.QUERY_FLAG_COUNT_ROWS)) {
            end.varint(1);
        }
        if (r.has(QwpEgressMsgKind.QUERY_FLAG_STATS)) {
            end.stats(1, 2, 3, 4, 0);
        }
        return new byte[][]{QwpEgressFrames.resultBatchOfLongs(r.requestId, 0, 42L), end.toFrame()};
    }

    private static void assertBackoffClampProbe(
            long startNanos,
            long maxDurationMs,
            long elapsedNanosAfterCleanup,
            long randomDraw,
            boolean isSleepExpected
    ) throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            AtomicLong nowNanos = new AtomicLong(startNanos);
            try (QwpEgressMockServer server = new QwpEgressMockServer(ALL_CAPABILITIES, r -> null);
                 QwpQueryClient client = QwpQueryClient.fromConfig("ws::addr=" + server.getAddress()
                         + ";auth_timeout_ms=2000;failover_max_attempts=3"
                         + ";failover_max_duration_ms=" + maxDurationMs
                         + ";failover_backoff_initial_ms=500;failover_backoff_max_ms=500;")) {
                client.connect();
                client.setFailoverNanoClockForTest(nowNanos::get);
                client.setFailoverRandomForTest(new FixedRandom(randomDraw));
                client.setAfterFailoverCleanupHookForTest(() -> {
                    nowNanos.addAndGet(elapsedNanosAfterCleanup);
                    Thread.currentThread().interrupt();
                });
                RecordingQueryHandler handler = new RecordingQueryHandler();
                try {
                    client.execute(SQL, handler, OPTIONS);
                    Assert.assertTrue("execute() must restore the interrupt", Thread.interrupted());
                } finally {
                    Thread.interrupted();
                }
                handler.assertOnlyError();
                Assert.assertEquals(WebSocketResponse.STATUS_INTERNAL_ERROR, handler.errorStatus);
                Assert.assertEquals(QwpEgressMsgKind.NO_ERROR_POSITION, handler.errorPosition);
                if (isSleepExpected) {
                    Assert.assertTrue(
                            handler.errorMessage,
                            handler.errorMessage.startsWith(
                                    "failover interrupted while backing off after attempt 1; last error: ")
                    );
                    Assert.assertEquals(1, server.handshakeCount());
                } else {
                    Assert.assertEquals("interrupted while waiting for server response", handler.errorMessage);
                    Assert.assertEquals(2, server.handshakeCount());
                }
                server.assertNoFailure();
            }
        });
    }

    private static void assertDisabledDurationSucceeds(
            long originNanos,
            long backoffInitialMs,
            boolean isProgrammatic
    ) throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            AtomicLong clockReads = new AtomicLong();
            try (QwpEgressMockServer server = new QwpEgressMockServer(ALL_CAPABILITIES, dropFirstQuery());
                 QwpQueryClient client = newClient(server, 0L, backoffInitialMs, isProgrammatic)) {
                client.connect();
                client.setFailoverNanoClockForTest(() -> {
                    clockReads.incrementAndGet();
                    return originNanos;
                });
                client.setFailoverRandomForTest(new FixedRandom(0L));
                RecordingQueryHandler handler = new RecordingQueryHandler();
                client.execute(SQL, handler, OPTIONS);
                handler.assertNoWrongOverloads();
                Assert.assertEquals(0, handler.errorCount);
                Assert.assertEquals(1, handler.endCount);
                Assert.assertEquals(1, handler.failoverResetCount);
                Assert.assertEquals(Collections.singletonList(42L), handler.values);
                Assert.assertEquals(2, server.handshakeCount());
                Assert.assertEquals(2, server.getRequests().size());
                Assert.assertEquals("disabled duration cap must not read failover clock", 0L, clockReads.get());
                server.assertNoFailure();
            }
        });
    }

    private static void assertExecuteWithClock(
            long originNanos,
            long maxDurationMs,
            long backoffInitialMs,
            long deltaAfterFailureNanos,
            boolean isProgrammatic,
            boolean isSuccessExpected
    ) throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            AtomicLong nowNanos = new AtomicLong(originNanos);
            AtomicInteger cleanups = new AtomicInteger();
            try (QwpEgressMockServer server = new QwpEgressMockServer(ALL_CAPABILITIES, dropFirstQuery());
                 QwpQueryClient client = newClient(server, maxDurationMs, backoffInitialMs, isProgrammatic)) {
                client.connect();
                client.setFailoverNanoClockForTest(nowNanos::get);
                client.setFailoverRandomForTest(new FixedRandom(0L));
                client.setAfterTransportFailureHookForTest(() -> nowNanos.addAndGet(deltaAfterFailureNanos));
                client.setAfterFailoverCleanupHookForTest(cleanups::incrementAndGet);
                RecordingQueryHandler handler = new RecordingQueryHandler();
                client.execute(SQL, handler, OPTIONS);
                if (isSuccessExpected) {
                    handler.assertNoWrongOverloads();
                    Assert.assertEquals(1, cleanups.get());
                    Assert.assertEquals(0, handler.errorCount);
                    Assert.assertEquals(1, handler.endCount);
                    Assert.assertEquals(1, handler.failoverResetCount);
                    Assert.assertEquals(Collections.singletonList(42L), handler.values);
                    Assert.assertEquals(2, server.handshakeCount());
                    Assert.assertEquals(2, server.getRequests().size());
                    Assert.assertTrue(client.isConnected());
                } else {
                    Assert.assertEquals("pre-cleanup expiry must not run cleanupFailedConnect", 0, cleanups.get());
                    handler.assertOnlyError();
                    Assert.assertEquals(0, handler.failoverResetCount);
                    Assert.assertEquals(server.getRequests().get(0).requestId, handler.errorRequestId);
                    Assert.assertEquals(WebSocketResponse.STATUS_INTERNAL_ERROR, handler.errorStatus);
                    Assert.assertTrue(handler.errorMessage, handler.errorMessage.startsWith(ATTEMPT_ONE_EXHAUSTED_PREFIX));
                    Assert.assertEquals(QwpEgressMsgKind.NO_ERROR_POSITION, handler.errorPosition);
                    Assert.assertEquals(1, server.handshakeCount());
                    Assert.assertTrue("pre-cleanup expiry must leave terminal failure latched", client.isConnected());

                    // Clear the test hook so the next execute() runs with a fresh budget: because
                    // pre-cleanup expiry left the terminal failure latched (not torn down), attempt 1
                    // intercepts it locally, runs failover cleanup, fires onFailoverReset, and replays.
                    client.setAfterTransportFailureHookForTest(null);
                    RecordingQueryHandler next = new RecordingQueryHandler();
                    client.execute(SQL, next, OPTIONS);
                    next.assertNoWrongOverloads();
                    Assert.assertEquals(1, cleanups.get());
                    Assert.assertEquals(0, next.errorCount);
                    Assert.assertEquals(1, next.endCount);
                    Assert.assertEquals(1, next.failoverResetCount);
                    Assert.assertEquals(Collections.singletonList(42L), next.values);
                    Assert.assertEquals(2, server.handshakeCount());
                    Assert.assertEquals(2, server.getRequests().size());
                }
                server.assertNoFailure();
            }
        });
    }

    private static void assertMultiAttemptExpiry(
            long originNanos,
            long maxDurationMs,
            long attemptOneFailureDeltaNanos,
            long attemptTwoFailureDeltaNanos,
            long attemptTwoCleanupDeltaNanos,
            boolean isPostCleanupExpected
    ) throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            AtomicLong nowNanos = new AtomicLong(originNanos);
            AtomicInteger failures = new AtomicInteger();
            AtomicInteger cleanups = new AtomicInteger();
            try (QwpEgressMockServer server = new QwpEgressMockServer(ALL_CAPABILITIES, r -> null);
                 QwpQueryClient client = QwpQueryClient.fromConfig("ws::addr=" + server.getAddress()
                         + ";auth_timeout_ms=2000;failover_max_attempts=4"
                         + ";failover_max_duration_ms=" + maxDurationMs
                         + ";failover_backoff_initial_ms=50;failover_backoff_max_ms=50;")) {
                client.connect();
                client.setFailoverNanoClockForTest(nowNanos::get);
                client.setFailoverRandomForTest(new FixedRandom(0L));
                client.setAfterTransportFailureHookForTest(() -> {
                    int n = failures.incrementAndGet();
                    if (n == 1) {
                        nowNanos.addAndGet(attemptOneFailureDeltaNanos);
                    } else if (n == 2) {
                        nowNanos.addAndGet(attemptTwoFailureDeltaNanos);
                    }
                });
                client.setAfterFailoverCleanupHookForTest(() -> {
                    if (cleanups.incrementAndGet() == 2) {
                        nowNanos.addAndGet(attemptTwoCleanupDeltaNanos);
                    }
                });
                RecordingQueryHandler handler = new RecordingQueryHandler();
                client.execute(SQL, handler, OPTIONS);
                Assert.assertEquals(2, failures.get());
                Assert.assertEquals(isPostCleanupExpected ? 2 : 1, cleanups.get());
                handler.assertOnlyError();
                Assert.assertEquals(1, handler.failoverResetCount);
                Assert.assertEquals(server.getRequests().get(1).requestId, handler.errorRequestId);
                Assert.assertEquals(WebSocketResponse.STATUS_INTERNAL_ERROR, handler.errorStatus);
                Assert.assertTrue(handler.errorMessage, handler.errorMessage.startsWith(ATTEMPT_TWO_EXHAUSTED_PREFIX));
                Assert.assertEquals(QwpEgressMsgKind.NO_ERROR_POSITION, handler.errorPosition);
                Assert.assertEquals(2, server.handshakeCount());
                Assert.assertEquals(2, server.getRequests().size());
                Assert.assertEquals(!isPostCleanupExpected, client.isConnected());
                server.assertNoFailure();
            }
        });
    }

    private static void assertPostCleanupExpiry(
            long originNanos,
            long maxDurationMs,
            long backoffInitialMs,
            long deltaAfterFailureNanos,
            long deltaAfterCleanupNanos
    ) throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            AtomicLong nowNanos = new AtomicLong(originNanos);
            AtomicInteger cleanups = new AtomicInteger();
            try (QwpEgressMockServer server = new QwpEgressMockServer(ALL_CAPABILITIES, dropFirstQuery());
                 QwpQueryClient client = newClient(server, maxDurationMs, backoffInitialMs, false)) {
                client.connect();
                client.setFailoverNanoClockForTest(nowNanos::get);
                client.setFailoverRandomForTest(new FixedRandom(0L));
                client.setAfterTransportFailureHookForTest(() -> nowNanos.addAndGet(deltaAfterFailureNanos));
                client.setAfterFailoverCleanupHookForTest(() -> {
                    cleanups.incrementAndGet();
                    nowNanos.addAndGet(deltaAfterCleanupNanos);
                });
                RecordingQueryHandler handler = new RecordingQueryHandler();
                client.execute(SQL, handler, OPTIONS);
                Assert.assertEquals(1, cleanups.get());
                handler.assertOnlyError();
                Assert.assertEquals(0, handler.failoverResetCount);
                Assert.assertEquals(server.getRequests().get(0).requestId, handler.errorRequestId);
                Assert.assertEquals(WebSocketResponse.STATUS_INTERNAL_ERROR, handler.errorStatus);
                Assert.assertTrue(handler.errorMessage, handler.errorMessage.startsWith(ATTEMPT_ONE_EXHAUSTED_PREFIX));
                Assert.assertEquals(QwpEgressMsgKind.NO_ERROR_POSITION, handler.errorPosition);
                Assert.assertEquals(1, server.handshakeCount());
                Assert.assertFalse(client.isConnected());

                // Client tore down its connection before aborting, so the next execute() reconnects cleanly.
                RecordingQueryHandler next = new RecordingQueryHandler();
                client.execute(SQL, next, OPTIONS);
                next.assertNoWrongOverloads();
                Assert.assertEquals(1, next.endCount);
                Assert.assertEquals(Collections.singletonList(42L), next.values);
                Assert.assertEquals(2, server.handshakeCount());
                Assert.assertEquals(2, server.getRequests().size());
                server.assertNoFailure();
            }
        });
    }

    private static QwpEgressMockServer.Responder dropFirstQuery() {
        AtomicInteger queries = new AtomicInteger();
        return r -> queries.getAndIncrement() == 0 ? null : answer(r);
    }

    private static QwpQueryClient newClient(
            QwpEgressMockServer server,
            long maxDurationMs,
            long backoffInitialMs,
            boolean isProgrammatic
    ) {
        if (isProgrammatic) {
            QwpQueryClient client = QwpQueryClient.fromConfig("ws::addr=" + server.getAddress() + ";auth_timeout_ms=2000;");
            client.withFailoverMaxDuration(maxDurationMs);
            client.withFailoverBackoff(backoffInitialMs, Math.max(backoffInitialMs, 1_000L));
            return client;
        }
        return QwpQueryClient.fromConfig("ws::addr=" + server.getAddress()
                + ";auth_timeout_ms=2000;failover_max_duration_ms=" + maxDurationMs
                + ";failover_backoff_initial_ms=" + backoffInitialMs
                + ";failover_backoff_max_ms=" + Math.max(backoffInitialMs, 1_000L) + ';');
    }

    private static final class FixedRandom extends Random {
        private final long value;

        private FixedRandom(long value) {
            this.value = value;
        }

        @Override
        public long nextLong() {
            return value;
        }
    }
}
