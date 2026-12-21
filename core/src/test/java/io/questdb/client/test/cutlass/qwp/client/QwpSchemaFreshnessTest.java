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

import io.questdb.client.cutlass.qwp.client.QwpSchemaFreshness;
import io.questdb.client.std.Rnd;
import io.questdb.client.test.tools.TestUtils;
import org.junit.Assert;
import org.junit.Test;

import java.util.ArrayList;
import java.util.List;

/**
 * Pins when a cached table schema counts as confirmed by the server. The
 * property test checks the guarantee the sender relies on against a log of
 * every confirmation the test handed out: a snapshot is never reported fresh
 * without a confirmation, or a failed re-check, within the age limit.
 */
public class QwpSchemaFreshnessTest {
    private static final long EPOCH = 1L;
    private static final long MAX_AGE = 1_000;

    @Test
    public void testAcceptedRowClearsPendingRecheck() {
        QwpSchemaFreshness freshness = new QwpSchemaFreshness();
        freshness.onRowRejected();
        Assert.assertTrue(freshness.isRecheckDue());
        freshness.onRowAccepted();
        Assert.assertFalse(freshness.isRecheckDue());
        Assert.assertFalse(freshness.takeRecheck(0, MAX_AGE, EPOCH));
    }

    @Test
    public void testClearConsultedResetsFlag() {
        QwpSchemaFreshness freshness = new QwpSchemaFreshness();
        freshness.markConsulted();
        Assert.assertTrue(freshness.isConsulted());
        freshness.clearConsulted();
        Assert.assertFalse(freshness.isConsulted());
    }

    @Test
    public void testConfirmationAtAgeLimitIsFreshAndOneNanoLaterExpired() {
        QwpSchemaFreshness freshness = new QwpSchemaFreshness();
        freshness.confirm(100);
        Assert.assertFalse(freshness.isExpired(100, MAX_AGE, -1, EPOCH));
        Assert.assertFalse(freshness.isExpired(100 + MAX_AGE, MAX_AGE, -1, EPOCH));
        Assert.assertTrue(freshness.isExpired(101 + MAX_AGE, MAX_AGE, -1, EPOCH));
    }

    @Test
    public void testConfirmRecheckConfirmsAndAnchorsRateLimitFromCompletion() {
        QwpSchemaFreshness freshness = new QwpSchemaFreshness();
        Assert.assertTrue(freshness.tryTakeRecheck(100, MAX_AGE, EPOCH));
        // Slow lookup completed 2 * MAX_AGE later.
        long completedAt = 100 + 2 * MAX_AGE;
        freshness.confirmRecheck(completedAt);
        Assert.assertFalse(freshness.isExpired(completedAt + MAX_AGE, MAX_AGE, -1, EPOCH));
        Assert.assertTrue(freshness.isExpired(completedAt + MAX_AGE + 1, MAX_AGE, -1, EPOCH));
        Assert.assertFalse(freshness.tryTakeRecheck(completedAt + MAX_AGE, MAX_AGE, EPOCH));
        Assert.assertTrue(freshness.takeRecheck(completedAt + MAX_AGE + 1, MAX_AGE, EPOCH));

        // Earlier completion timestamp never regresses recheckNanos.
        freshness.confirmRecheck(completedAt);
        Assert.assertFalse(freshness.tryTakeRecheck(completedAt + MAX_AGE + 1 + MAX_AGE, MAX_AGE, EPOCH));
        Assert.assertTrue(freshness.takeRecheck(completedAt + MAX_AGE + 1 + MAX_AGE + 1, MAX_AGE, EPOCH));
    }

    @Test
    public void testConfirmationsSurviveClockWrap() {
        QwpSchemaFreshness freshness = new QwpSchemaFreshness();
        freshness.confirm(Long.MAX_VALUE - 10);
        // System.nanoTime() may wrap; only differences carry meaning.
        Assert.assertFalse(freshness.isExpired(Long.MIN_VALUE + 10, MAX_AGE, -1, EPOCH));
        freshness.confirm(Long.MIN_VALUE + 5);
        Assert.assertFalse(freshness.isExpired(Long.MIN_VALUE + 5 + MAX_AGE, MAX_AGE, -1, EPOCH));
        Assert.assertTrue(freshness.isExpired(Long.MIN_VALUE + 6 + MAX_AGE, MAX_AGE, -1, EPOCH));
    }

    @Test
    public void testCoveredFrameConfirmsAsOfItsFlush() {
        QwpSchemaFreshness freshness = new QwpSchemaFreshness();
        freshness.markConsulted();
        freshness.onFramePublished(5, 200, 4);
        Assert.assertTrue("an unacknowledged frame confirms nothing", freshness.isExpired(200, MAX_AGE, 4, EPOCH));
        Assert.assertFalse(freshness.isExpired(200 + MAX_AGE, MAX_AGE, 5, EPOCH));
        Assert.assertTrue(freshness.isExpired(201 + MAX_AGE, MAX_AGE, 5, EPOCH));
    }

    @Test
    public void testEarlierConfirmationNeverReplacesLaterOne() {
        QwpSchemaFreshness freshness = new QwpSchemaFreshness();
        freshness.confirm(500);
        freshness.confirm(100);
        Assert.assertFalse(freshness.isExpired(500 + MAX_AGE, MAX_AGE, -1, EPOCH));
        Assert.assertTrue(freshness.isExpired(501 + MAX_AGE, MAX_AGE, -1, EPOCH));

        // A covered frame flushed before the latest confirmation does not age it either.
        freshness.onFramePublished(7, 50, 6);
        Assert.assertFalse(freshness.isExpired(500 + MAX_AGE, MAX_AGE, 7, EPOCH));
        Assert.assertTrue(freshness.isExpired(501 + MAX_AGE, MAX_AGE, 7, EPOCH));
    }

    @Test
    public void testFailedCheckDefersNextCheckByAgeLimit() {
        QwpSchemaFreshness freshness = new QwpSchemaFreshness();
        freshness.deferCheck(300, EPOCH);
        Assert.assertFalse(freshness.isExpired(300 + MAX_AGE, MAX_AGE, -1, EPOCH));
        Assert.assertTrue(freshness.isExpired(301 + MAX_AGE, MAX_AGE, -1, EPOCH));

        freshness.confirm(0);
        freshness.deferCheck(5_000, EPOCH);
        Assert.assertFalse(freshness.isExpired(5_000 + MAX_AGE, MAX_AGE, -1, EPOCH));
        Assert.assertTrue(freshness.isExpired(5_001 + MAX_AGE, MAX_AGE, -1, EPOCH));
        // A confirmation after the failed check counts from its own time.
        freshness.confirm(7_000);
        Assert.assertFalse(freshness.isExpired(7_000 + MAX_AGE, MAX_AGE, -1, EPOCH));
        Assert.assertTrue(freshness.isExpired(7_001 + MAX_AGE, MAX_AGE, -1, EPOCH));
    }

    @Test
    public void testDeferredCheckAppliesOnlyToSameConnectionEpoch() {
        QwpSchemaFreshness freshness = new QwpSchemaFreshness();
        Assert.assertFalse(freshness.isCheckDeferred(100, MAX_AGE, EPOCH));
        freshness.deferCheck(300, EPOCH);
        Assert.assertTrue(freshness.isCheckDeferred(300, MAX_AGE, EPOCH));
        Assert.assertTrue(freshness.isCheckDeferred(300 + MAX_AGE, MAX_AGE, EPOCH));
        Assert.assertFalse(freshness.isCheckDeferred(301 + MAX_AGE, MAX_AGE, EPOCH));
        Assert.assertFalse(freshness.isCheckDeferred(300, MAX_AGE, EPOCH + 1));

        Assert.assertFalse(freshness.isExpired(300 + MAX_AGE, MAX_AGE, -1, EPOCH));
        Assert.assertTrue(freshness.isExpired(300, MAX_AGE, -1, EPOCH + 1));

        freshness.onRowRejected();
        Assert.assertFalse(freshness.takeRecheck(300 + MAX_AGE, MAX_AGE, EPOCH));
        Assert.assertTrue(freshness.takeRecheck(300 + MAX_AGE, MAX_AGE, EPOCH + 1));
    }

    @Test
    public void testScaledDeferralOutlastsMaxAgeAndClearsOnReconnect() {
        QwpSchemaFreshness freshness = new QwpSchemaFreshness();
        long scaled = 5 * MAX_AGE;
        freshness.deferCheck(300, scaled, EPOCH);
        Assert.assertTrue(freshness.isCheckDeferred(300 + MAX_AGE + 1, MAX_AGE, EPOCH));
        Assert.assertFalse(freshness.isExpired(300 + MAX_AGE + 1, MAX_AGE, -1, EPOCH));
        freshness.onRowRejected();
        Assert.assertFalse(freshness.takeRecheck(300 + MAX_AGE + 1, MAX_AGE, EPOCH));

        Assert.assertTrue(freshness.isCheckDeferred(300 + scaled, MAX_AGE, EPOCH));
        Assert.assertFalse(freshness.isCheckDeferred(301 + scaled, MAX_AGE, EPOCH));
        Assert.assertTrue(freshness.isExpired(301 + scaled, MAX_AGE, -1, EPOCH));
        Assert.assertTrue(freshness.takeRecheck(301 + scaled, MAX_AGE, EPOCH));

        // Reconnect clears a scaled deferral immediately.
        freshness.deferCheck(300, scaled, EPOCH);
        Assert.assertFalse(freshness.isCheckDeferred(300, MAX_AGE, EPOCH + 1));
        Assert.assertTrue(freshness.isExpired(300, MAX_AGE, -1, EPOCH + 1));

        // Negative or shorter deferrals floor at maxAgeNanos.
        freshness.deferCheck(500, -100, EPOCH);
        Assert.assertTrue(freshness.isCheckDeferred(500 + MAX_AGE, MAX_AGE, EPOCH));
        Assert.assertFalse(freshness.isCheckDeferred(501 + MAX_AGE, MAX_AGE, EPOCH));

        freshness.deferCheck(600, MAX_AGE / 2, EPOCH);
        Assert.assertTrue(freshness.isCheckDeferred(600 + MAX_AGE, MAX_AGE, EPOCH));
        Assert.assertFalse(freshness.isCheckDeferred(601 + MAX_AGE, MAX_AGE, EPOCH));

        // Scaled deferral survives System.nanoTime() wraparound.
        freshness.deferCheck(Long.MAX_VALUE - 10, scaled, EPOCH);
        Assert.assertTrue(freshness.isCheckDeferred(Long.MAX_VALUE - 10 + scaled, MAX_AGE, EPOCH));
        Assert.assertFalse(freshness.isCheckDeferred(Long.MAX_VALUE - 9 + scaled, MAX_AGE, EPOCH));
    }

    @Test
    public void testLegacyFallbackTransitionTracking() {
        QwpSchemaFreshness freshness = new QwpSchemaFreshness();
        Assert.assertTrue(freshness.recordLegacyFallback("schema_unavailable"));
        Assert.assertFalse(freshness.recordLegacyFallback("schema_unavailable"));
        Assert.assertTrue(freshness.recordLegacyFallback("wire_down"));
        Assert.assertFalse(freshness.recordLegacyFallback("wire_down"));
        freshness.clearLegacyFallback();
        Assert.assertTrue(freshness.recordLegacyFallback("wire_down"));
    }

    @Test
    public void testPendingSchemaRefreshFlagLifecycle() {
        QwpSchemaFreshness freshness = new QwpSchemaFreshness();
        Assert.assertFalse(freshness.hasPendingSchemaRefresh());
        freshness.markPendingSchemaRefresh();
        Assert.assertTrue(freshness.hasPendingSchemaRefresh());
        freshness.clearPendingSchemaRefresh();
        Assert.assertFalse(freshness.hasPendingSchemaRefresh());
    }

    @Test
    public void testTryTakeRecheckRateLimitsAndMarksDueWhenDeferred() {
        QwpSchemaFreshness freshness = new QwpSchemaFreshness();
        Assert.assertTrue(freshness.tryTakeRecheck(100, MAX_AGE, EPOCH));
        Assert.assertFalse(freshness.isRecheckDue());
        Assert.assertFalse(freshness.tryTakeRecheck(100 + MAX_AGE, MAX_AGE, EPOCH));
        Assert.assertTrue(freshness.isRecheckDue());
        Assert.assertTrue(freshness.takeRecheck(101 + MAX_AGE, MAX_AGE, EPOCH));
        Assert.assertFalse(freshness.isRecheckDue());
    }

    @Test
    public void testFrameAfterCoveredFrameWaitsInTurn() {
        QwpSchemaFreshness freshness = new QwpSchemaFreshness();
        freshness.markConsulted();
        freshness.onFramePublished(5, 200, 4);
        freshness.markConsulted();
        // Publishing the next frame first confirms the covered one, then waits itself.
        freshness.onFramePublished(6, 300, 5);
        Assert.assertFalse(freshness.isExpired(200 + MAX_AGE, MAX_AGE, 5, EPOCH));
        Assert.assertTrue(freshness.isExpired(201 + MAX_AGE, MAX_AGE, 5, EPOCH));
        Assert.assertFalse(freshness.isExpired(300 + MAX_AGE, MAX_AGE, 6, EPOCH));
        Assert.assertTrue(freshness.isExpired(301 + MAX_AGE, MAX_AGE, 6, EPOCH));
    }

    @Test
    public void testIsExpiredWithSeparateDeferralFloorAndUnboundedMaxAge() {
        QwpSchemaFreshness freshness = new QwpSchemaFreshness();
        freshness.confirm(100);

        // Long.MAX_VALUE maxAgeNanos never expires after confirmation.
        Assert.assertFalse(freshness.isExpired(100, Long.MAX_VALUE, MAX_AGE, -1, EPOCH));
        Assert.assertFalse(freshness.isExpired(Long.MAX_VALUE, Long.MAX_VALUE, MAX_AGE, -1, EPOCH));

        // Large TTL (60x) expires after 60 * MAX_AGE, and a failed check defers only
        // by the shorter deferral floor (MAX_AGE), not the 60x TTL.
        long largeTtl = 60 * MAX_AGE;
        Assert.assertFalse(freshness.isExpired(100 + largeTtl, largeTtl, MAX_AGE, -1, EPOCH));
        Assert.assertTrue(freshness.isExpired(101 + largeTtl, largeTtl, MAX_AGE, -1, EPOCH));

        long failedAt = 200 + largeTtl;
        freshness.deferCheck(failedAt, EPOCH);
        Assert.assertFalse(freshness.isExpired(failedAt + MAX_AGE, largeTtl, MAX_AGE, -1, EPOCH));
        Assert.assertTrue(freshness.isExpired(failedAt + MAX_AGE + 1, largeTtl, MAX_AGE, -1, EPOCH));

        // Small TTL (< 1 s): failed check with short wait respects the smaller floor,
        // while a longer wait duration still dominates via Math.max.
        long smallTtl = 100;
        freshness.deferCheck(failedAt + 10_000, 10, EPOCH);
        Assert.assertFalse(freshness.isExpired(failedAt + 10_000 + smallTtl, smallTtl, smallTtl, -1, EPOCH));
        Assert.assertTrue(freshness.isExpired(failedAt + 10_000 + smallTtl + 1, smallTtl, smallTtl, -1, EPOCH));

        freshness.deferCheck(failedAt + 20_000, 500, EPOCH);
        Assert.assertFalse(freshness.isExpired(failedAt + 20_000 + 500, smallTtl, smallTtl, -1, EPOCH));
        Assert.assertTrue(freshness.isExpired(failedAt + 20_000 + 501, smallTtl, smallTtl, -1, EPOCH));
    }

    @Test
    public void testNeverConfirmedIsExpired() {
        QwpSchemaFreshness freshness = new QwpSchemaFreshness();
        Assert.assertTrue(freshness.isExpired(0, MAX_AGE, -1, EPOCH));
        Assert.assertTrue(freshness.isExpired(0, Long.MAX_VALUE, Long.MAX_VALUE, EPOCH));
        Assert.assertFalse(freshness.isConsulted());
    }

    @Test
    public void testOldestUnacknowledgedFrameWaits() {
        QwpSchemaFreshness freshness = new QwpSchemaFreshness();
        freshness.markConsulted();
        freshness.onFramePublished(5, 200, 4);
        freshness.markConsulted();
        freshness.onFramePublished(6, 300, 4);
        // Frame 6 was published while frame 5 waited, so only frame 5 confirms.
        Assert.assertFalse(freshness.isExpired(200 + MAX_AGE, MAX_AGE, 6, EPOCH));
        Assert.assertTrue(freshness.isExpired(201 + MAX_AGE, MAX_AGE, 6, EPOCH));
    }

    @Test
    public void testPublishClearsConsultedMark() {
        QwpSchemaFreshness freshness = new QwpSchemaFreshness();
        freshness.markConsulted();
        Assert.assertTrue(freshness.isConsulted());
        freshness.onFramePublished(0, 0, -1);
        Assert.assertFalse(freshness.isConsulted());
    }

    @Test
    public void testRecheckFollowsRejectedRow() {
        QwpSchemaFreshness freshness = new QwpSchemaFreshness();
        Assert.assertFalse(freshness.isRecheckDue());
        Assert.assertFalse(freshness.takeRecheck(0, MAX_AGE, EPOCH));
        freshness.onRowRejected();
        Assert.assertTrue(freshness.isRecheckDue());
        Assert.assertTrue(freshness.takeRecheck(0, MAX_AGE, EPOCH));
        Assert.assertFalse("taking the re-check clears the due flag", freshness.isRecheckDue());
        Assert.assertFalse(freshness.takeRecheck(0, MAX_AGE, EPOCH));
    }

    @Test
    public void testRecheckRunsAtMostOncePerInterval() {
        QwpSchemaFreshness freshness = new QwpSchemaFreshness();
        freshness.onRowRejected();
        Assert.assertTrue(freshness.takeRecheck(Long.MAX_VALUE - 10, MAX_AGE, EPOCH));
        freshness.onRowRejected();
        // Differences only, so the interval holds across a clock wrap.
        Assert.assertFalse(freshness.takeRecheck(Long.MAX_VALUE - 10 + MAX_AGE, MAX_AGE, EPOCH));
        Assert.assertTrue("a rejection deferred by the interval stays due", freshness.isRecheckDue());
        Assert.assertTrue(freshness.takeRecheck(Long.MAX_VALUE - 9 + MAX_AGE, MAX_AGE, EPOCH));
        Assert.assertFalse(freshness.isRecheckDue());
    }

    @Test
    public void testRecheckWaitsIntervalAfterUnansweredCheck() {
        QwpSchemaFreshness freshness = new QwpSchemaFreshness();
        freshness.onRowRejected();
        Assert.assertTrue(freshness.takeRecheck(0, MAX_AGE, EPOCH));
        // The lookup waited past the interval and got no answer.
        freshness.deferCheck(MAX_AGE + 1, EPOCH);
        freshness.onRowRejected();
        Assert.assertFalse(freshness.takeRecheck(2 * MAX_AGE + 1, MAX_AGE, EPOCH));
        Assert.assertTrue(freshness.isRecheckDue());
        Assert.assertTrue(freshness.takeRecheck(2 * MAX_AGE + 2, MAX_AGE, EPOCH));
    }

    @Test
    public void testRandomSequencesNeverReportUnconfirmedSnapshotFresh() {
        Rnd rnd = TestUtils.generateRandom(null);
        for (int run = 0; run < 2_000; run++) {
            QwpSchemaFreshness freshness = new QwpSchemaFreshness();
            List<long[]> frames = new ArrayList<>();
            List<Long> confirmations = new ArrayList<>();
            List<Long> failedChecks = new ArrayList<>();
            long now = rnd.nextLong();
            long okFsn = -1;
            long nextFsn = 0;
            int steps = 1 + rnd.nextInt(40);
            for (int step = 0; step < steps; step++) {
                now += rnd.nextInt(700);
                switch (rnd.nextInt(5)) {
                    case 0:
                        // A DESCRIBE confirms as of a moment no later than now.
                        long describedAt = now - rnd.nextInt(50);
                        freshness.confirm(describedAt);
                        confirmations.add(describedAt);
                        break;
                    case 1:
                        long flushedAt = now - rnd.nextInt(50);
                        nextFsn += 1 + rnd.nextInt(3);
                        freshness.markConsulted();
                        freshness.onFramePublished(nextFsn, flushedAt, okFsn);
                        frames.add(new long[]{nextFsn, flushedAt});
                        break;
                    case 2:
                        okFsn = Math.min(nextFsn, okFsn + rnd.nextInt(4));
                        break;
                    case 3:
                        freshness.deferCheck(now, EPOCH);
                        failedChecks.add(now);
                        break;
                    default:
                        break;
                }
                if (!freshness.isExpired(now, MAX_AGE, okFsn, EPOCH)) {
                    Assert.assertTrue("run " + run + " step " + step + ": reported fresh without a confirmation",
                            isJustified(now, okFsn, frames, confirmations, failedChecks));
                }
            }
        }
    }

    private static boolean isJustified(
            long now,
            long okFsn,
            List<long[]> frames,
            List<Long> confirmations,
            List<Long> failedChecks
    ) {
        for (int i = 0, n = confirmations.size(); i < n; i++) {
            if (now - confirmations.get(i) <= MAX_AGE) {
                return true;
            }
        }
        for (int i = 0, n = failedChecks.size(); i < n; i++) {
            if (now - failedChecks.get(i) <= MAX_AGE) {
                return true;
            }
        }
        for (int i = 0, n = frames.size(); i < n; i++) {
            long[] frame = frames.get(i);
            if (frame[0] <= okFsn && now - frame[1] <= MAX_AGE) {
                return true;
            }
        }
        return false;
    }
}
