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

import io.questdb.client.cutlass.qwp.client.QwpSendBacklog;
import io.questdb.client.std.Rnd;
import io.questdb.client.test.tools.TestUtils;
import org.junit.Assert;
import org.junit.Test;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.TimeUnit;

/**
 * Pins live send-backlog detection, hysteresis, ring overflow handling, and
 * clock-wraparound safety for {@link QwpSendBacklog}.
 */
public class QwpSendBacklogTest {
    private static final long AGE_THRESHOLD = QwpSendBacklog.DEFAULT_BACKLOG_AGE_THRESHOLD_NANOS;
    private static final long EPOCH = 1L;
    private static final long MS = TimeUnit.MILLISECONDS.toNanos(1L);
    private static final long UNSENT_AGE = QwpSendBacklog.DEFAULT_UNSENT_AGE_THRESHOLD_NANOS;
    private static final long UNSENT_FRAMES = QwpSendBacklog.DEFAULT_UNSENT_FRAME_THRESHOLD;

    @Test
    public void testDeferredFramesDoNotTriggerAckAgeBacklogWhenSent() {
        QwpSendBacklog backlog = new QwpSendBacklog();
        // Deferred frames leave the client immediately (sentFsn advances) while the
        // server withholds OK ACKs until commit (okFsn stays -1).
        backlog.onDeferredFramePublished(0, 0, -1);
        backlog.onDeferredFramePublished(1, 10 * MS, 0);
        backlog.onDeferredFramePublished(2, 20 * MS, 1);
        backlog.onDeferredFramePublished(3, 30 * MS, 2);

        // Even well past AGE_THRESHOLD, an idle healthy wire with sentFsn caught up is never backlogged.
        Assert.assertFalse(backlog.isBacklogged(10 * AGE_THRESHOLD, -1, 3, 0, EPOCH));
        Assert.assertFalse(backlog.isBacklogged(10 * AGE_THRESHOLD, -1, 3, UNSENT_FRAMES - 1, EPOCH));
    }

    @Test
    public void testDeferredUnsentBurstTriggersAndClearsWhenSent() {
        QwpSendBacklog backlog = new QwpSendBacklog();
        backlog.onDeferredFramePublished(0, 0, -1);
        backlog.onDeferredFramePublished(1, 10 * MS, -1);
        backlog.onDeferredFramePublished(2, 20 * MS, -1);
        backlog.onDeferredFramePublished(3, 30 * MS, -1);

        // Below unsent age threshold or frame threshold: not backlogged.
        Assert.assertFalse(backlog.isBacklogged(UNSENT_AGE - 1, -1, -1, UNSENT_FRAMES, EPOCH));
        Assert.assertFalse(backlog.isBacklogged(UNSENT_AGE, -1, -1, UNSENT_FRAMES - 1, EPOCH));
        // Unsent burst past UNSENT_AGE latches deferredUnsentTargetFsn = 3.
        Assert.assertTrue(backlog.isBacklogged(UNSENT_AGE, -1, -1, UNSENT_FRAMES, EPOCH));
        // Stays latched while sentFsn < 3 even if unsentFrames drops below threshold.
        Assert.assertTrue(backlog.isBacklogged(UNSENT_AGE + 10 * MS, -1, 2, 1, EPOCH));
        // Clears as soon as sentFsn reaches 3, even though okFsn is still -1.
        Assert.assertFalse(backlog.isBacklogged(10 * AGE_THRESHOLD, -1, 3, 0, EPOCH));

        // Connection epoch change also clears a latched deferred-unsent target.
        backlog.onDeferredFramePublished(4, 11 * AGE_THRESHOLD, 3);
        backlog.onDeferredFramePublished(5, 11 * AGE_THRESHOLD + 10 * MS, 3);
        backlog.onDeferredFramePublished(6, 11 * AGE_THRESHOLD + 20 * MS, 3);
        backlog.onDeferredFramePublished(7, 11 * AGE_THRESHOLD + 30 * MS, 3);
        Assert.assertTrue(backlog.isBacklogged(11 * AGE_THRESHOLD + UNSENT_AGE, -1, 3, UNSENT_FRAMES, EPOCH));
        Assert.assertFalse(backlog.isBacklogged(11 * AGE_THRESHOLD + UNSENT_AGE, -1, 4, 3, EPOCH + 1));
    }

    @Test
    public void testDeferredAndCommitFramesTrackIndependently() {
        QwpSendBacklog backlog = new QwpSendBacklog();
        backlog.onDeferredFramePublished(0, 0, 0);
        // A later commit frame still triggers ACK age backlog when the server stalls its OK.
        backlog.onFramePublished(1, 100 * MS, -1);
        Assert.assertFalse(backlog.isBacklogged(100 * MS + AGE_THRESHOLD - 1, -1, 1, 0, EPOCH));
        Assert.assertTrue(backlog.isBacklogged(100 * MS + AGE_THRESHOLD, -1, 1, 0, EPOCH));
        Assert.assertFalse(backlog.isBacklogged(100 * MS + AGE_THRESHOLD + MS, 1, 1, 0, EPOCH));
    }

    @Test
    public void testSmallUnsentDeferredStallTripsAgeThresholdAndClearsWhenSent() {
        QwpSendBacklog backlog = new QwpSendBacklog();
        // Fewer than UNSENT_FRAMES (1..3) deferred frames stalled unsent behind a slow I/O loop.
        backlog.onDeferredFramePublished(0, 0, -1);
        backlog.onDeferredFramePublished(1, 10 * MS, -1);

        Assert.assertFalse(backlog.isBacklogged(AGE_THRESHOLD - 1, -1, -1, 2, EPOCH));
        Assert.assertTrue(backlog.isBacklogged(AGE_THRESHOLD, -1, -1, 2, EPOCH));
        // Clears immediately once sentFsn advances past FSN 1, even though okFsn remains -1.
        Assert.assertFalse(backlog.isBacklogged(AGE_THRESHOLD + MS, -1, 1, 0, EPOCH));
    }

    @Test
    public void testFourArgIsBackloggedPreservesDeferredUnsentState() {
        QwpSendBacklog backlog = new QwpSendBacklog();
        backlog.onDeferredFramePublished(0, 0, -1);
        // 4-arg call checks only ackRing and must not wipe deferredUnsentRing.
        Assert.assertFalse(backlog.isBacklogged(10 * MS, -1, 1, EPOCH));
        Assert.assertTrue(backlog.isBacklogged(AGE_THRESHOLD, -1, -1, 1, EPOCH));
    }

    @Test
    public void testMinLongSampleTimestampEvictionRecordsLatency() {
        QwpSendBacklog backlog = new QwpSendBacklog();
        long t0 = Long.MIN_VALUE;
        backlog.onFramePublished(0, t0, -1);
        backlog.onFramePublished(1, t0 + AGE_THRESHOLD + 40 * MS, -1);
        // Evicting sample 0 (published at exact Long.MIN_VALUE) at t0 + AGE_THRESHOLD + 50 ms
        // must record lastAckedLatencyNanos = 300 ms and trigger backlog even though sample 1 is only 10 ms old.
        Assert.assertTrue(backlog.isBacklogged(t0 + AGE_THRESHOLD + 50 * MS, 0, 1, 0, EPOCH));
    }

    @Test
    public void testEmptyAndFullyAckedAreNeverBacklogged() {
        QwpSendBacklog backlog = new QwpSendBacklog();
        Assert.assertFalse(backlog.isBacklogged(0, -1, 0, EPOCH));
        Assert.assertFalse(backlog.isBacklogged(AGE_THRESHOLD * 10, -1, 100, EPOCH));

        backlog.onFramePublished(0, 0, -1);
        Assert.assertFalse(backlog.isBacklogged(AGE_THRESHOLD * 10, 0, 0, EPOCH));

        backlog.onFramePublished(1, AGE_THRESHOLD, 1);
        Assert.assertFalse(backlog.isBacklogged(AGE_THRESHOLD * 10, 1, 0, EPOCH));

        // Ignore non-increasing FSNs.
        backlog.onFramePublished(1, AGE_THRESHOLD * 2, 0);
        backlog.onFramePublished(0, AGE_THRESHOLD * 2, 0);
        Assert.assertFalse(backlog.isBacklogged(AGE_THRESHOLD * 10, 1, 0, EPOCH));
    }

    @Test
    public void testAgeThresholdTriggersEvenWithZeroUnsentFrames() {
        QwpSendBacklog backlog = new QwpSendBacklog();
        backlog.onFramePublished(0, 100, -1);

        Assert.assertFalse(backlog.isBacklogged(100 + AGE_THRESHOLD - 1, -1, 0, EPOCH));
        Assert.assertTrue(backlog.isBacklogged(100 + AGE_THRESHOLD, -1, 0, EPOCH));

        // Clears as soon as FSN 0 is acknowledged.
        Assert.assertFalse(backlog.isBacklogged(100 + AGE_THRESHOLD + MS, 0, 0, EPOCH));
    }

    @Test
    public void testUnsentBurstThresholdTriggersBeforeAgeThreshold() {
        QwpSendBacklog backlog = new QwpSendBacklog();
        backlog.onFramePublished(0, 0, -1);
        backlog.onFramePublished(1, 10 * MS, -1);
        backlog.onFramePublished(2, 20 * MS, -1);
        backlog.onFramePublished(3, 30 * MS, -1);

        // Below unsent age threshold: not backlogged yet.
        Assert.assertFalse(backlog.isBacklogged(UNSENT_AGE - 1, -1, UNSENT_FRAMES, EPOCH));
        // Below unsent frame threshold at unsent age: not backlogged yet.
        Assert.assertFalse(backlog.isBacklogged(UNSENT_AGE, -1, UNSENT_FRAMES - 1, EPOCH));
        // At both thresholds: backlogged well before AGE_THRESHOLD.
        Assert.assertTrue(backlog.isBacklogged(UNSENT_AGE, -1, UNSENT_FRAMES, EPOCH));
    }

    @Test
    public void testHysteresisLatchesTargetAndClearsOrRelatchesOnDrain() {
        QwpSendBacklog backlog = new QwpSendBacklog();
        backlog.onFramePublished(0, 0, -1);
        backlog.onFramePublished(1, 60 * MS, -1);
        backlog.onFramePublished(2, 120 * MS, -1);

        // Triggers at AGE_THRESHOLD and latches backlogTargetFsn = 2.
        Assert.assertTrue(backlog.isBacklogged(AGE_THRESHOLD, -1, 0, EPOCH));

        // FSN 0 and 1 acked; FSN 2 is only 140 ms old, yet target 2 stays latched.
        Assert.assertTrue(backlog.isBacklogged(260 * MS, 1, 0, EPOCH));

        // FSN 3 published fresh, then target 2 is acked -> FSN 2's ACK took 160 ms (< 250 ms)
        // and FSN 3 is only 10 ms old, so backlog clears immediately.
        backlog.onFramePublished(3, 270 * MS, 1);
        Assert.assertFalse(backlog.isBacklogged(280 * MS, 2, 0, EPOCH));

        // If a slow ACK arrives while a newer frame is still unacked, backlog re-latches on
        // the newer frame even before that newer frame ages to AGE_THRESHOLD.
        backlog.onFramePublished(4, 300 * MS, 2);
        Assert.assertTrue(backlog.isBacklogged(600 * MS, 2, 0, EPOCH));
        backlog.onFramePublished(5, 590 * MS, 2);
        // FSN 4 acked at t = 600 ms (300 ms latency >= AGE_THRESHOLD); FSN 5 is only 10 ms old,
        // yet backlog stays active until FSN 5 drains (or ACKs become fast again).
        Assert.assertTrue(backlog.isBacklogged(600 * MS, 4, 0, EPOCH));
        // FSN 6 published fresh, then FSN 5 acks quickly (20 ms latency < AGE_THRESHOLD): clears.
        backlog.onFramePublished(6, 605 * MS, 4);
        Assert.assertFalse(backlog.isBacklogged(610 * MS, 5, 0, EPOCH));
        Assert.assertFalse(backlog.isBacklogged(615 * MS, 6, 0, EPOCH));
    }

    @Test
    public void testConnectionEpochChangeClearsLatchedTarget() {
        QwpSendBacklog backlog = new QwpSendBacklog();
        backlog.onFramePublished(0, 0, -1);
        backlog.onFramePublished(1, 200 * MS, -1);
        Assert.assertTrue(backlog.isBacklogged(AGE_THRESHOLD, -1, 0, EPOCH));

        // FSN 0 was acked; on the same epoch target 1 keeps it backlogged.
        Assert.assertTrue(backlog.isBacklogged(260 * MS, 0, 0, EPOCH));
        // On a new connection epoch, the latched target clears and FSN 1 (60 ms old) is fresh.
        Assert.assertFalse(backlog.isBacklogged(260 * MS, 0, 0, EPOCH + 1));
    }

    @Test
    public void testRingOverflowPromotionAndCumulativeAckPastOverflow() {
        QwpSendBacklog backlog = new QwpSendBacklog();
        // Fill all 16 ring slots (FSN 0..15, spaced 50 ms apart -> 0..750 ms).
        for (int i = 0; i < 16; i++) {
            backlog.onFramePublished(i, i * 50L * MS, -1);
        }
        // 17th sample goes to overflow slot (FSN 16 at 800 ms); 18th stays tracked via lastPublished.
        backlog.onFramePublished(16, 800 * MS, -1);
        backlog.onFramePublished(17, 850 * MS, -1);
        backlog.onFramePublished(18, 900 * MS, -1);

        // Acking FSN 0 frees a slot, so overflow FSN 16 promotes into the ring.
        Assert.assertTrue(backlog.isBacklogged(900 * MS, 0, 0, EPOCH));
        // Publish FSN 19 while ring is full again -> becomes new overflow.
        backlog.onFramePublished(19, 950 * MS, 0);

        // Cumulative ack covers FSN 0..15, leaving promoted FSN 16 (800 ms) at the head.
        Assert.assertTrue(backlog.isBacklogged(1_100 * MS, 15, 0, EPOCH));

        // Giant cumulative ack jumps past both ring (16) and overflow (19), while FSN 20 remains unacked.
        backlog.onFramePublished(20, 1_110 * MS, 15);
        // After epoch change clears latched target, FSN 20 (seeded from lastPublished) is only 10 ms old.
        Assert.assertFalse(backlog.isBacklogged(1_120 * MS, 19, 0, EPOCH + 1));
        // FSN 20 ages past AGE_THRESHOLD and triggers backlog again.
        Assert.assertTrue(backlog.isBacklogged(1_110 * MS + AGE_THRESHOLD, 19, 0, EPOCH + 1));
    }

    @Test
    public void testClockWraparound() {
        QwpSendBacklog backlog = new QwpSendBacklog();
        long start = Long.MAX_VALUE - 20 * MS;
        backlog.onFramePublished(0, start, -1);
        // Sample interval across wrap.
        backlog.onFramePublished(1, start + 60 * MS, -1);

        Assert.assertFalse(backlog.isBacklogged(start + AGE_THRESHOLD - 1, -1, 0, EPOCH));
        Assert.assertTrue(backlog.isBacklogged(start + AGE_THRESHOLD, -1, 0, EPOCH));
        // Unsent threshold across wrap on a fresh monitor.
        QwpSendBacklog unsent = new QwpSendBacklog();
        unsent.onFramePublished(0, start, -1);
        Assert.assertFalse(unsent.isBacklogged(start + UNSENT_AGE - 1, -1, UNSENT_FRAMES, EPOCH));
        Assert.assertTrue(unsent.isBacklogged(start + UNSENT_AGE, -1, UNSENT_FRAMES, EPOCH));
    }

    @Test
    public void testRandomSequencesPreserveBacklogInvariants() {
        Rnd rnd = TestUtils.generateRandom(null);
        for (int run = 0; run < 2_000; run++) {
            QwpSendBacklog backlog = new QwpSendBacklog();
            List<long[]> published = new ArrayList<>();
            long now = rnd.nextLong();
            long okFsn = -1L;
            long nextFsn = 0L;
            long epoch = 1L;
            long latchedTarget = -1L;
            long prevOkFsn = -1L;
            boolean hasSlowAck = false;
            int steps = 1 + rnd.nextInt(60);
            for (int step = 0; step < steps; step++) {
                now += rnd.nextInt(80) * MS;
                switch (rnd.nextInt(4)) {
                    case 0:
                    case 1:
                        backlog.onFramePublished(nextFsn, now, okFsn);
                        published.add(new long[]{nextFsn, now});
                        nextFsn++;
                        break;
                    case 2:
                        if (nextFsn > 0) {
                            long maxAdvance = nextFsn - 1 - okFsn;
                            if (maxAdvance > 0) {
                                okFsn += 1 + rnd.nextInt((int) maxAdvance);
                            }
                        }
                        break;
                    default:
                        epoch++;
                        latchedTarget = -1L;
                        hasSlowAck = false;
                        break;
                }
                if (okFsn > prevOkFsn) {
                    if (hasAgedAckedInRange(published, prevOkFsn, okFsn, now, AGE_THRESHOLD)) {
                        hasSlowAck = true;
                    }
                    prevOkFsn = okFsn;
                }
                if (latchedTarget != -1L && okFsn >= latchedTarget) {
                    latchedTarget = -1L;
                }
                long unsent = rnd.nextInt(8);
                boolean isBacklogged = backlog.isBacklogged(now, okFsn, unsent, epoch);
                if (nextFsn == 0 || okFsn >= nextFsn - 1) {
                    Assert.assertFalse("run " + run + " step " + step + ": drained wire reported backlogged",
                            isBacklogged);
                    latchedTarget = -1L;
                    hasSlowAck = false;
                    continue;
                }
                if (isBacklogged) {
                    boolean justifiedByLatch = latchedTarget != -1L && okFsn < latchedTarget;
                    boolean justifiedByOracle = hasAgedUnacked(published, now, okFsn,
                            unsent >= UNSENT_FRAMES ? UNSENT_AGE : AGE_THRESHOLD);
                    Assert.assertTrue("run " + run + " step " + step + ": backlogged without justification",
                            justifiedByLatch || justifiedByOracle || hasSlowAck);
                    if (!justifiedByLatch) {
                        latchedTarget = nextFsn - 1;
                    }
                } else {
                    hasSlowAck = false;
                    // The latest published frame is always tracked when unacked; if even it
                    // reached AGE_THRESHOLD (or UNSENT_AGE with enough unsent frames), backlog
                    // must have triggered.
                    long[] latest = published.get(published.size() - 1);
                    long latestAge = now - latest[1];
                    Assert.assertTrue("run " + run + " step " + step + ": missed aged latest unacked frame",
                            latestAge < AGE_THRESHOLD
                                    && (unsent < UNSENT_FRAMES || latestAge < UNSENT_AGE));
                }
            }
        }
    }

    private static boolean hasAgedAckedInRange(
            List<long[]> published,
            long prevOkFsn,
            long okFsn,
            long now,
            long minAgeNanos
    ) {
        for (int i = 0, n = published.size(); i < n; i++) {
            long[] entry = published.get(i);
            if (entry[0] > prevOkFsn && entry[0] <= okFsn && now - entry[1] >= minAgeNanos) {
                return true;
            }
        }
        return false;
    }

    private static boolean hasAgedUnacked(List<long[]> published, long now, long okFsn, long minAgeNanos) {
        for (int i = 0, n = published.size(); i < n; i++) {
            long[] entry = published.get(i);
            if (entry[0] > okFsn && now - entry[1] >= minAgeNanos) {
                return true;
            }
        }
        return false;
    }
}
