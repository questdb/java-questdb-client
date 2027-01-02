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

import java.math.BigInteger;
import java.util.Random;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * Regression tests for exponential failover backoff saturation in
 * {@link QwpQueryClient} (issue #153): large {@code failover_backoff_initial_ms}
 * values must saturate to {@code failover_backoff_max_ms} instead of wrapping
 * to zero or a small positive value under left-shift overflow.
 */
public class QwpQueryClientFailoverBackoffTest {
    private static final int ALL_CAPABILITIES = QwpEgressMsgKind.CAP_QUERY_FLAGS | QwpEgressMsgKind.CAP_QUERY_DETAILS;
    private static final QwpQueryOptions OPTIONS = new QwpQueryOptions().countRows(true).stats(true).errorPosition(true);
    private static final String SQL = "SELECT x FROM t";

    @Test
    public void testFailoverBackoffCapMatchesBigIntegerOracleAcrossBoundaries() {
        long[] initials = {
                1L,
                2L,
                3L,
                50L,
                100L,
                1_000L,
                (1L << 33) - 1L,
                1L << 33,
                (1L << 33) + 1L,
                1L << 34,
                (1L << 34) + 1L,
                (1L << 60) - 1L,
                1L << 60,
                (1L << 60) + 1L,
                (1L << 61) - 1L,
                1L << 61,
                (1L << 61) + 1L,
                (1L << 62) - 1L,
                1L << 62,
                (1L << 62) + 1L,
                Long.MAX_VALUE - 1L,
                Long.MAX_VALUE
        };
        long[] maxCandidates = {
                1L,
                1_000L,
                1L << 34,
                1L << 61,
                1L << 62,
                Long.MAX_VALUE - 1L,
                Long.MAX_VALUE
        };

        for (long initial : initials) {
            BigInteger biInitial = BigInteger.valueOf(initial);
            for (long max : maxCandidates) {
                if (max < initial) {
                    continue;
                }
                BigInteger biMax = BigInteger.valueOf(max);
                for (int attempt = 1; attempt <= 70; attempt++) {
                    long expected = biInitial.shiftLeft(attempt - 1).min(biMax).longValueExact();
                    long actual = QwpQueryClient.failoverBackoffCapMsForTest(initial, max, attempt);
                    Assert.assertEquals(
                            "mismatch for initial=" + initial + ", max=" + max + ", attempt=" + attempt,
                            expected,
                            actual
                    );
                }
                Assert.assertEquals(
                        "attempt=Integer.MAX_VALUE must saturate to max",
                        max,
                        QwpQueryClient.failoverBackoffCapMsForTest(initial, max, Integer.MAX_VALUE)
                );
            }
            // Exact match when max == initial (and max == initial + 1 when representable)
            Assert.assertEquals(initial, QwpQueryClient.failoverBackoffCapMsForTest(initial, initial, 1));
            Assert.assertEquals(initial, QwpQueryClient.failoverBackoffCapMsForTest(initial, initial, 5));
            if (initial < Long.MAX_VALUE) {
                long plusOne = initial + 1L;
                Assert.assertEquals(initial, QwpQueryClient.failoverBackoffCapMsForTest(initial, plusOne, 1));
                Assert.assertEquals(plusOne, QwpQueryClient.failoverBackoffCapMsForTest(initial, plusOne, 2));
            }
        }
    }

    @Test
    public void testFailoverBackoffCapEdgeCasesAndKnownWrapTriggers() {
        // Known pre-fix non-negative wrap triggers that bypassed (base < 0L) in issue #153:
        // (1L << 60) << 4 == 0L on attempt 5
        Assert.assertEquals(Long.MAX_VALUE, QwpQueryClient.failoverBackoffCapMsForTest(1L << 60, Long.MAX_VALUE, 5));
        // ((1L << 62) + 1L) << 2 == 4L on attempt 3
        Assert.assertEquals(Long.MAX_VALUE, QwpQueryClient.failoverBackoffCapMsForTest((1L << 62) + 1L, Long.MAX_VALUE, 3));
        // ((1L << 61) + 1L) << 3 == 8L on attempt 4
        Assert.assertEquals(Long.MAX_VALUE, QwpQueryClient.failoverBackoffCapMsForTest((1L << 61) + 1L, Long.MAX_VALUE, 4));
        // (1L << 62) << 2 == 0L on attempt 3
        Assert.assertEquals(Long.MAX_VALUE, QwpQueryClient.failoverBackoffCapMsForTest(1L << 62, Long.MAX_VALUE, 3));
        // (1L << 34) << 30 == 0L on attempt 31
        Assert.assertEquals(Long.MAX_VALUE, QwpQueryClient.failoverBackoffCapMsForTest(1L << 34, Long.MAX_VALUE, 31));

        // Exact shift=62 boundary and shift>=63 saturation (no Java mod-64 shift wrap)
        Assert.assertEquals(1L << 62, QwpQueryClient.failoverBackoffCapMsForTest(1L, Long.MAX_VALUE, 63));
        Assert.assertEquals(Long.MAX_VALUE, QwpQueryClient.failoverBackoffCapMsForTest(2L, Long.MAX_VALUE, 63));
        Assert.assertEquals(Long.MAX_VALUE, QwpQueryClient.failoverBackoffCapMsForTest(1L, Long.MAX_VALUE, 64));
        Assert.assertEquals(Long.MAX_VALUE, QwpQueryClient.failoverBackoffCapMsForTest(1L, Long.MAX_VALUE, 65));
        Assert.assertEquals(Long.MAX_VALUE, QwpQueryClient.failoverBackoffCapMsForTest(1L, Long.MAX_VALUE, 128));

        // Non-positive bounds yield 0L
        Assert.assertEquals(0L, QwpQueryClient.failoverBackoffCapMsForTest(0L, 1_000L, 1));
        Assert.assertEquals(0L, QwpQueryClient.failoverBackoffCapMsForTest(-1L, 1_000L, 3));
        Assert.assertEquals(0L, QwpQueryClient.failoverBackoffCapMsForTest(Long.MIN_VALUE, Long.MAX_VALUE, 3));
        Assert.assertEquals(0L, QwpQueryClient.failoverBackoffCapMsForTest(50L, 0L, 1));
        Assert.assertEquals(0L, QwpQueryClient.failoverBackoffCapMsForTest(50L, -1L, 3));
        Assert.assertEquals(0L, QwpQueryClient.failoverBackoffCapMsForTest(50L, Long.MIN_VALUE, 3));

        // Defensive handling for initial > max and attempt <= 1 (including Integer.MIN_VALUE underflow guard)
        Assert.assertEquals(50L, QwpQueryClient.failoverBackoffCapMsForTest(100L, 50L, 1));
        Assert.assertEquals(50L, QwpQueryClient.failoverBackoffCapMsForTest(100L, 50L, 4));
        Assert.assertEquals(50L, QwpQueryClient.failoverBackoffCapMsForTest(50L, 1_000L, 0));
        Assert.assertEquals(50L, QwpQueryClient.failoverBackoffCapMsForTest(50L, 1_000L, -5));
        Assert.assertEquals(50L, QwpQueryClient.failoverBackoffCapMsForTest(50L, 1_000L, Integer.MIN_VALUE));

        // Standard default progression (50 -> 100 -> 200 -> 400 -> 800 -> 1000)
        Assert.assertEquals(50L, QwpQueryClient.failoverBackoffCapMsForTest(50L, 1_000L, 1));
        Assert.assertEquals(100L, QwpQueryClient.failoverBackoffCapMsForTest(50L, 1_000L, 2));
        Assert.assertEquals(200L, QwpQueryClient.failoverBackoffCapMsForTest(50L, 1_000L, 3));
        Assert.assertEquals(400L, QwpQueryClient.failoverBackoffCapMsForTest(50L, 1_000L, 4));
        Assert.assertEquals(800L, QwpQueryClient.failoverBackoffCapMsForTest(50L, 1_000L, 5));
        Assert.assertEquals(1_000L, QwpQueryClient.failoverBackoffCapMsForTest(50L, 1_000L, 6));
        Assert.assertEquals(1_000L, QwpQueryClient.failoverBackoffCapMsForTest(50L, 1_000L, 10));
    }

    @Test(timeout = 30_000)
    public void testExecuteFailoverBackoffWrapToZeroSaturatesOnAttemptFive() throws Exception {
        // Pre-fix: (1L << 60) << 4 == 0L on attempt 5 bypassed (base < 0L), collapsed capped to 0L,
        // skipped Thread.sleep entirely, and reconnected for attempt 6 without honoring the backoff.
        assertExecuteBackoffProbe(1L << 60, Long.MAX_VALUE, false, 5, true, 0L, 0L, 0L, 0L, 10_000L);
    }

    @Test(timeout = 30_000)
    public void testExecuteFailoverBackoffWrapToSmallPositiveSaturatesOnAttemptThree() throws Exception {
        // Pre-fix: ((1L << 62) + 1L) << 2 == 4L (> 0L) on attempt 3 bypassed (base < 0L), collapsing
        // capped to 4L so random draw 10_000L % 4L == 0L skipped Thread.sleep completely.
        // Uses programmatic withFailoverBackoff(...) to exercise the builder path as well as fromConfig.
        assertExecuteBackoffProbe((1L << 62) + 1L, Long.MAX_VALUE, true, 3, true, 0L, 0L, 10_000L);
    }

    @Test(timeout = 30_000)
    public void testExecuteFailoverBackoffExactDoublingAndFiniteMaxCapInExecuteLoop() throws Exception {
        // Pins the exact cap progression 53 -> 106 -> 131 inside executeImpl() using prime
        // initialMs=53 and finite maxMs=131 (where attempt 3 clamps 212 down to 131).
        // With a pending interrupt on attempt K, Thread.sleep(draw % capped) is entered iff
        // (draw % capped) != 0, distinguishing exact divisibility with zero wall-clock sleeps:
        //  - Attempt 1 (cap == 53):  draw 53 skips sleep (rejects cap > 53, e.g. attempt+1 or maxMs);
        //                            draw 52 enters sleep (rejects cap == 1).
        //  - Attempt 2 (cap == 106): draw 106 skips sleep (rejects cap == 131);
        //                            draw 53 enters sleep (rejects cap == 53 / no doubling).
        //  - Attempt 3 (cap == 131): draw 131 skips sleep (rejects uncapped 212 / Long.MAX_VALUE);
        //                            draw 106 enters sleep (rejects cap == 106 or 53).
        assertExecuteBackoffProbe(53L, 131L, false, 1, false, 53L);
        assertExecuteBackoffProbe(53L, 131L, false, 1, true, 52L);
        assertExecuteBackoffProbe(53L, 131L, false, 2, false, 0L, 106L);
        assertExecuteBackoffProbe(53L, 131L, false, 2, true, 0L, 53L);
        assertExecuteBackoffProbe(53L, 131L, false, 3, false, 0L, 0L, 131L);
        assertExecuteBackoffProbe(53L, 131L, false, 3, true, 0L, 0L, 106L);
    }

    @Test
    public void testSetFailoverRandomForTestRejectsNull() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            try (QwpQueryClient client = QwpQueryClient.fromConfig("ws::addr=localhost:9000;")) {
                try {
                    client.setFailoverRandomForTest(null);
                    Assert.fail("expected IllegalArgumentException for null random");
                } catch (IllegalArgumentException e) {
                    Assert.assertEquals("random cannot be null", e.getMessage());
                }
            }
        });
    }

    /**
     * Drives {@link QwpQueryClient#execute} to {@code interruptOnAttempt}, injects a thread
     * interrupt right after that attempt's transport failure, and asserts whether
     * {@code delay = draw % capped} was non-zero ({@code expectSleepInterrupted == true}) or
     * zero ({@code expectSleepInterrupted == false}, skipping {@code Thread.sleep} and reaching
     * the next reconnect).
     */
    private static void assertExecuteBackoffProbe(
            long initialMs,
            long maxMs,
            boolean configureProgrammatically,
            int interruptOnAttempt,
            boolean expectSleepInterrupted,
            long... draws
    ) throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            String baseConfig = "ws::addr=";
            try (QwpEgressMockServer server = new QwpEgressMockServer(ALL_CAPABILITIES, r -> null);
                 QwpQueryClient client = configureProgrammatically
                         ? QwpQueryClient.fromConfig(baseConfig + server.getAddress() + ";auth_timeout_ms=2000;")
                         : QwpQueryClient.fromConfig(baseConfig + server.getAddress()
                         + ";auth_timeout_ms=2000;failover_max_attempts=" + (interruptOnAttempt + 2)
                         + ";failover_max_duration_ms=20000"
                         + ";failover_backoff_initial_ms=" + initialMs
                         + ";failover_backoff_max_ms=" + maxMs + ";")) {
                if (configureProgrammatically) {
                    client.withFailoverMaxAttempts(interruptOnAttempt + 2);
                    client.withFailoverMaxDuration(20_000L);
                    client.withFailoverBackoff(initialMs, maxMs);
                }
                client.connect();
                AtomicInteger randomDraws = new AtomicInteger();
                client.setFailoverRandomForTest(new SequenceRandom(randomDraws, draws));
                AtomicInteger failures = new AtomicInteger();
                client.setAfterTransportFailureHookForTest(() -> {
                    if (failures.incrementAndGet() == interruptOnAttempt) {
                        Thread.currentThread().interrupt();
                    }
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
                Assert.assertEquals(interruptOnAttempt, randomDraws.get());
                if (expectSleepInterrupted) {
                    Assert.assertTrue(
                            handler.errorMessage,
                            handler.errorMessage.startsWith(
                                    "failover interrupted while backing off after attempt "
                                            + interruptOnAttempt + "; last error: ")
                    );
                    Assert.assertEquals(interruptOnAttempt, server.handshakeCount());
                } else {
                    Assert.assertEquals("interrupted while waiting for server response", handler.errorMessage);
                    Assert.assertEquals(interruptOnAttempt + 1, server.handshakeCount());
                }
                server.assertNoFailure();
            }
        });
    }

    private static final class SequenceRandom extends Random {
        private final AtomicInteger calls;
        private final long[] values;

        private SequenceRandom(AtomicInteger calls, long... values) {
            this.calls = calls;
            this.values = values;
        }

        @Override
        public long nextLong() {
            int idx = calls.getAndIncrement();
            return idx < values.length ? values[idx] : values[values.length - 1];
        }
    }
}
