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

import java.util.concurrent.TimeUnit;

/**
 * Tracks unacknowledged frames published by a sender so schema lookups do not
 * stall the producer behind a live store-and-forward or slow-server backlog.
 * <p>
 * The producer thread records published frame sequence numbers alongside their
 * publish times in a fixed-size ring. When an unacknowledged frame waits at
 * least {@link #DEFAULT_BACKLOG_AGE_THRESHOLD_NANOS}, or when at least
 * {@link #DEFAULT_UNSENT_FRAME_THRESHOLD} frames sit unsent behind the I/O
 * loop past {@link #DEFAULT_UNSENT_AGE_THRESHOLD_NANOS}, the monitor latches
 * the current published FSN as a drain target and reports the wire backlogged
 * until OK-level acknowledgements reach that target and no remaining backlog
 * meets the criteria.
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

    private final long[] sampleFsns = new long[CAPACITY];
    private final long[] sampleNanos = new long[CAPACITY];
    private long backlogTargetFsn = NO_FSN;
    private int count;
    private boolean hasConnectionEpoch;
    private int head;
    private long lastAckedLatencyNanos;
    private long lastConnectionEpoch;
    private long lastPublishedFsn = NO_FSN;
    private long lastPublishedNanos;
    private long lastSampleNanos;
    private long overflowFsn = NO_FSN;
    private long overflowNanos;

    /**
     * Reports whether unacknowledged or unsent frames indicate a live backlog
     * that would stall a synchronous schema lookup on {@code connectionEpoch}.
     */
    public boolean isBacklogged(long nowNanos, long okFsn, long unsentFrames, long connectionEpoch) {
        if (!hasConnectionEpoch || lastConnectionEpoch != connectionEpoch) {
            hasConnectionEpoch = true;
            lastConnectionEpoch = connectionEpoch;
            backlogTargetFsn = NO_FSN;
            lastAckedLatencyNanos = 0L;
        }
        evictAcked(okFsn, nowNanos);
        if (lastPublishedFsn == NO_FSN || okFsn >= lastPublishedFsn) {
            return false;
        }
        if (backlogTargetFsn != NO_FSN) {
            if (okFsn < backlogTargetFsn) {
                return true;
            }
            backlogTargetFsn = NO_FSN;
        }
        assert count > 0;
        long oldestAgeNanos = nowNanos - sampleNanos[head];
        if (oldestAgeNanos >= DEFAULT_BACKLOG_AGE_THRESHOLD_NANOS
                || lastAckedLatencyNanos >= DEFAULT_BACKLOG_AGE_THRESHOLD_NANOS
                || (unsentFrames >= DEFAULT_UNSENT_FRAME_THRESHOLD
                && oldestAgeNanos >= DEFAULT_UNSENT_AGE_THRESHOLD_NANOS)) {
            backlogTargetFsn = lastPublishedFsn;
            return true;
        }
        return false;
    }

    /**
     * Records a published frame {@code fsn} at {@code nowNanos} while the
     * server has acknowledged up to {@code okFsn}.
     */
    public void onFramePublished(long fsn, long nowNanos, long okFsn) {
        evictAcked(okFsn, nowNanos);
        if (fsn <= lastPublishedFsn) {
            return;
        }
        lastPublishedFsn = fsn;
        lastPublishedNanos = nowNanos;
        if (fsn <= okFsn) {
            backlogTargetFsn = NO_FSN;
            lastAckedLatencyNanos = 0L;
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

    private void evictAcked(long okFsn, long nowNanos) {
        boolean hasEvicted = false;
        long newestEvictedNanos = 0L;
        while (count > 0 && sampleFsns[head] <= okFsn) {
            newestEvictedNanos = sampleNanos[head];
            hasEvicted = true;
            head = (head + 1) & MASK;
            count--;
        }
        if (overflowFsn != NO_FSN && overflowFsn <= okFsn) {
            newestEvictedNanos = overflowNanos;
            hasEvicted = true;
            overflowFsn = NO_FSN;
        }
        if (count < CAPACITY && overflowFsn != NO_FSN) {
            pushSample(overflowFsn, overflowNanos);
            overflowFsn = NO_FSN;
        }
        if (lastPublishedFsn == NO_FSN || okFsn >= lastPublishedFsn) {
            count = 0;
            head = 0;
            overflowFsn = NO_FSN;
            backlogTargetFsn = NO_FSN;
            lastAckedLatencyNanos = 0L;
        } else {
            if (hasEvicted) {
                lastAckedLatencyNanos = nowNanos - newestEvictedNanos;
            }
            if (count == 0) {
                pushSample(lastPublishedFsn, lastPublishedNanos);
            }
        }
    }

    private void pushSample(long fsn, long nanos) {
        int tail = (head + count) & MASK;
        sampleFsns[tail] = fsn;
        sampleNanos[tail] = nanos;
        count++;
        lastSampleNanos = nanos;
    }
}
