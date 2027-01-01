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

package io.questdb.client.cutlass.qwp.client;

import org.jetbrains.annotations.TestOnly;

import java.util.concurrent.TimeUnit;

/**
 * Tracks unacknowledged frames published by a sender so schema lookups do not
 * stall the producer behind a live store-and-forward or slow-server backlog.
 * <p>
 * The producer thread records published frame sequence numbers alongside their
 * publish times in fixed-size rings:
 * <ul>
 *   <li>Commit-bearing and rollback frames ({@link #onFramePublished}) are
 *   tracked against server OK-level acknowledgements ({@code okFsn}). When an
 *   unacknowledged frame waits at least {@link #DEFAULT_BACKLOG_AGE_THRESHOLD_NANOS},
 *   or when at least {@link #DEFAULT_UNSENT_FRAME_THRESHOLD} frames sit unsent
 *   behind the I/O loop past {@link #DEFAULT_UNSENT_AGE_THRESHOLD_NANOS}, the
 *   monitor latches the current published FSN as a drain target until OK-level
 *   acknowledgements catch up.</li>
 *   <li>Deferred frames ({@link #onDeferredFramePublished}, carrying
 *   {@code FLAG_DEFER_COMMIT}) intentionally receive no server OK until the
 *   enclosing transaction commits or rolls back, so they are tracked against
 *   wire send progress ({@code sentFsn}): once sent onto the wire they clear
 *   immediately and never trip on an idle healthy open transaction, while
 *   frames that remain unsent behind a stalled I/O loop trip either the unsent
 *   burst trigger or the {@link #DEFAULT_BACKLOG_AGE_THRESHOLD_NANOS} age
 *   threshold.</li>
 * </ul>
 * <p>
 * The producer thread owns this object; it is not thread-safe.
 */
public final class QwpSendBacklog {
    public static final long DEFAULT_BACKLOG_AGE_THRESHOLD_NANOS = TimeUnit.MILLISECONDS.toNanos(250L);
    public static final long DEFAULT_UNSENT_AGE_THRESHOLD_NANOS = TimeUnit.MILLISECONDS.toNanos(50L);
    public static final long DEFAULT_UNSENT_FRAME_THRESHOLD = 4L;
    private static final int CAPACITY = 16;
    private static final int MASK = CAPACITY - 1;
    private static final long NO_FSN = -1L;
    private static final long SAMPLE_INTERVAL_NANOS = TimeUnit.MILLISECONDS.toNanos(50L);

    private final SampleRing ackRing = new SampleRing();
    private final SampleRing deferredUnsentRing = new SampleRing();
    private long backlogTargetFsn = NO_FSN;
    private long deferredUnsentTargetFsn = NO_FSN;
    private boolean hasConnectionEpoch;
    private long lastAckedLatencyNanos;
    private long lastConnectionEpoch;

    /**
     * Test-only ACK-ring overload: updates connection-epoch state (clearing
     * latched targets on epoch transition) and evaluates only the ACK ring
     * without consulting or evicting the deferred-unsent ring.
     */
    @TestOnly
    public boolean isBacklogged(long nowNanos, long okFsn, long unsentFrames, long connectionEpoch) {
        updateConnectionEpoch(connectionEpoch);
        return isAckBacklogged(nowNanos, okFsn, unsentFrames);
    }

    /**
     * Reports whether unacknowledged commit/rollback frames (against {@code okFsn})
     * or unsent deferred frames (against {@code sentFsn}) indicate a live backlog
     * that would stall a synchronous schema lookup on {@code connectionEpoch}.
     */
    public boolean isBacklogged(
            long nowNanos,
            long okFsn,
            long sentFsn,
            long unsentFrames,
            long connectionEpoch
    ) {
        updateConnectionEpoch(connectionEpoch);
        boolean isAckBacklogged = isAckBacklogged(nowNanos, okFsn, unsentFrames);
        boolean isDeferredUnsentBacklogged = isDeferredUnsentBacklogged(nowNanos, sentFsn, unsentFrames);
        return isAckBacklogged || isDeferredUnsentBacklogged;
    }

    /**
     * Records a published deferred frame ({@code FLAG_DEFER_COMMIT}) at
     * {@code nowNanos} while the I/O loop has already written up to
     * {@code sentFsn} onto the wire.
     */
    public void onDeferredFramePublished(long fsn, long nowNanos, long sentFsn) {
        deferredUnsentRing.evictUpTo(sentFsn);
        if (deferredUnsentRing.isDrained(sentFsn)) {
            deferredUnsentTargetFsn = NO_FSN;
        }
        if (fsn <= deferredUnsentRing.lastPublishedFsn) {
            return;
        }
        deferredUnsentRing.record(fsn, nowNanos, sentFsn);
    }

    /**
     * Records a published ACK-expecting frame {@code fsn} at {@code nowNanos}
     * while the server has acknowledged up to {@code okFsn}.
     */
    public void onFramePublished(long fsn, long nowNanos, long okFsn) {
        evictAcked(okFsn, nowNanos);
        if (fsn <= ackRing.lastPublishedFsn) {
            return;
        }
        ackRing.record(fsn, nowNanos, okFsn);
    }

    private void evictAcked(long okFsn, long nowNanos) {
        boolean hasEvicted = ackRing.evictUpTo(okFsn);
        if (ackRing.isDrained(okFsn)) {
            backlogTargetFsn = NO_FSN;
            lastAckedLatencyNanos = 0L;
        } else if (hasEvicted) {
            lastAckedLatencyNanos = nowNanos - ackRing.newestEvictedNanos;
        }
    }

    private boolean isAckBacklogged(long nowNanos, long okFsn, long unsentFrames) {
        evictAcked(okFsn, nowNanos);
        if (ackRing.isDrained(okFsn)) {
            return false;
        }
        if (backlogTargetFsn != NO_FSN) {
            if (okFsn < backlogTargetFsn) {
                return true;
            }
            backlogTargetFsn = NO_FSN;
        }
        assert ackRing.count > 0;
        long oldestAgeNanos = nowNanos - ackRing.oldestSampleNanos();
        if (oldestAgeNanos >= DEFAULT_BACKLOG_AGE_THRESHOLD_NANOS
                || lastAckedLatencyNanos >= DEFAULT_BACKLOG_AGE_THRESHOLD_NANOS
                || (unsentFrames >= DEFAULT_UNSENT_FRAME_THRESHOLD
                && oldestAgeNanos >= DEFAULT_UNSENT_AGE_THRESHOLD_NANOS)) {
            backlogTargetFsn = ackRing.lastPublishedFsn;
            return true;
        }
        return false;
    }

    private boolean isDeferredUnsentBacklogged(long nowNanos, long sentFsn, long unsentFrames) {
        deferredUnsentRing.evictUpTo(sentFsn);
        if (deferredUnsentRing.isDrained(sentFsn)) {
            deferredUnsentTargetFsn = NO_FSN;
            return false;
        }
        if (deferredUnsentTargetFsn != NO_FSN) {
            if (sentFsn < deferredUnsentTargetFsn) {
                return true;
            }
            deferredUnsentTargetFsn = NO_FSN;
        }
        assert deferredUnsentRing.count > 0;
        long oldestAgeNanos = nowNanos - deferredUnsentRing.oldestSampleNanos();
        if (oldestAgeNanos >= DEFAULT_BACKLOG_AGE_THRESHOLD_NANOS
                || (unsentFrames >= DEFAULT_UNSENT_FRAME_THRESHOLD
                && oldestAgeNanos >= DEFAULT_UNSENT_AGE_THRESHOLD_NANOS)) {
            deferredUnsentTargetFsn = deferredUnsentRing.lastPublishedFsn;
            return true;
        }
        return false;
    }

    private void updateConnectionEpoch(long connectionEpoch) {
        if (!hasConnectionEpoch || lastConnectionEpoch != connectionEpoch) {
            hasConnectionEpoch = true;
            lastConnectionEpoch = connectionEpoch;
            backlogTargetFsn = NO_FSN;
            deferredUnsentTargetFsn = NO_FSN;
            lastAckedLatencyNanos = 0L;
        }
    }

    private static final class SampleRing {
        private final long[] sampleFsns = new long[CAPACITY];
        private final long[] sampleNanos = new long[CAPACITY];
        private int count;
        private int head;
        private long lastPublishedFsn = NO_FSN;
        private long lastPublishedNanos;
        private long lastSampleNanos;
        private long newestEvictedNanos;
        private long overflowFsn = NO_FSN;
        private long overflowNanos;

        private boolean evictUpTo(long watermarkFsn) {
            boolean hasEvicted = false;
            while (count > 0 && sampleFsns[head] <= watermarkFsn) {
                newestEvictedNanos = sampleNanos[head];
                hasEvicted = true;
                head = (head + 1) & MASK;
                count--;
            }
            if (overflowFsn != NO_FSN && overflowFsn <= watermarkFsn) {
                newestEvictedNanos = overflowNanos;
                hasEvicted = true;
                overflowFsn = NO_FSN;
            }
            if (count < CAPACITY && overflowFsn != NO_FSN) {
                pushSample(overflowFsn, overflowNanos);
                overflowFsn = NO_FSN;
            }
            if (lastPublishedFsn == NO_FSN || watermarkFsn >= lastPublishedFsn) {
                count = 0;
                head = 0;
                overflowFsn = NO_FSN;
            } else if (count == 0) {
                pushSample(lastPublishedFsn, lastPublishedNanos);
            }
            return hasEvicted;
        }

        private boolean isDrained(long watermarkFsn) {
            return lastPublishedFsn == NO_FSN || watermarkFsn >= lastPublishedFsn;
        }

        private long oldestSampleNanos() {
            return sampleNanos[head];
        }

        private void pushSample(long fsn, long nanos) {
            int tail = (head + count) & MASK;
            sampleFsns[tail] = fsn;
            sampleNanos[tail] = nanos;
            count++;
            lastSampleNanos = nanos;
        }

        private void record(long fsn, long nowNanos, long watermarkFsn) {
            lastPublishedFsn = fsn;
            lastPublishedNanos = nowNanos;
            if (fsn <= watermarkFsn) {
                return;
            }
            if (count == 0) {
                pushSample(fsn, nowNanos);
                return;
            }
            if (count < CAPACITY) {
                if (nowNanos - lastSampleNanos >= SAMPLE_INTERVAL_NANOS) {
                    pushSample(fsn, nowNanos);
                }
            } else if (overflowFsn == NO_FSN) {
                overflowFsn = fsn;
                overflowNanos = nowNanos;
            }
        }
    }
}
