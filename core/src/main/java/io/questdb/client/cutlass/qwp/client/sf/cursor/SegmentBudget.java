/*******************************************************************************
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

package io.questdb.client.cutlass.qwp.client.sf.cursor;

import org.jetbrains.annotations.TestOnly;

import java.util.Arrays;
import java.util.function.LongSupplier;

/**
 * The {@code sf_max_total_bytes} budget: an upper bound on the bytes the
 * cursor rings charged to it may hold -- every segment a ring owns (active
 * and sealed, plus on disk the one pre-created for its next rotation), in
 * memory or on disk, plus each slot's live side-file bytes.
 * <p>
 * A {@code Sender} built on its own charges a private budget. A sender pool
 * hands one budget to every sender it builds, so {@code sf_max_total_bytes}
 * caps the pool as a whole: growing the pool adds connections, not buffer
 * memory. Each {@link SegmentManager} keeps its own worker thread and charges
 * the budget as it provisions and trims segments. The pool declares its maximum
 * size as the budget's sharers ({@link #getMaxSharers()}), against whose share
 * each sender sizes its strict transactions.
 * <p>
 * The cap is enforced when a ring's {@link SegmentProvisioner} creates the
 * segment a rotation needs, and a pre-created one only ever takes free room;
 * bytes a ring already owns when it registers (a
 * recovered slot) are charged even when they exceed it. A ring below its
 * minimum working set -- the active segment plus the one it rotates into --
 * is charged past the cap, so a budget shared by {@code n} rings can be
 * exceeded by up to {@code n} segments. A refused producer retries on its
 * backpressure poll; room appears when a manager trims.
 * <p>
 * Thread-safe. All state is guarded by this object's monitor, a leaf lock:
 * managers and provisioners call in while holding their own lock and nothing
 * calls back out. Side-file gauges are read under the monitor, so they must be
 * wait-free and must not throw.
 */
public final class SegmentBudget {

    private static final LongSupplier[] EMPTY_GAUGES = new LongSupplier[0];
    private final long capacityBytes;
    // The declared upper bound on senders that charge this budget at once: 1 for
    // a private budget, the maximum size of a pool for the pool's budget.
    private final int maxSharers;
    // Published for wait-free reads on hasTransactionRoom(): max(maxSharers, registeredRings).
    private volatile int effectiveSharers;
    private int registeredRings;
    private long segmentBytes;
    // Live gauges of each charged slot's .symbol-dict side-file bytes. Read on
    // every cap check rather than folded into segmentBytes: a dictionary
    // grows out-of-band on producer threads, so an incremental mirror would
    // drift, while a live read cannot. Copy-on-write snapshot array so
    // getSideFileBytes() stays wait-free on hasTransactionRoom() (O(1) when
    // empty in memory mode) while add/remove run only on cold ring register/
    // deregister under this monitor. Each gauge is a pair of volatile reads
    // (PersistedSymbolDict.occupiedDiskBytes()) and must stay wait-free.
    private volatile LongSupplier[] sideFileGauges = EMPTY_GAUGES;

    /**
     * A budget declared for one sender ({@link #getMaxSharers()} is {@code 1}).
     * <p>
     * Callers sharing one budget across several senders via
     * {@code storeAndForwardSharedBudget} should prefer
     * {@link #SegmentBudget(long, int)} so every sender knows the full sharer
     * count before sibling senders are constructed. If more than
     * {@code maxSharers} rings register on this budget at once, strict
     * transactions automatically size against the live registered count.
     */
    public SegmentBudget(long capacityBytes) {
        this(capacityBytes, 1);
    }

    /**
     * A budget that at most {@code maxSharers} senders charge at once, as the
     * senders of a pool of that maximum size do. See {@link #getMaxSharers()}.
     */
    public SegmentBudget(long capacityBytes, int maxSharers) {
        if (capacityBytes <= 0) {
            throw new IllegalArgumentException("capacityBytes must be positive: " + capacityBytes);
        }
        if (maxSharers < 1) {
            throw new IllegalArgumentException("maxSharers must be positive: " + maxSharers);
        }
        this.capacityBytes = capacityBytes;
        this.maxSharers = maxSharers;
        this.effectiveSharers = maxSharers;
    }

    /**
     * Segment bytes plus live side-file bytes currently charged.
     */
    public synchronized long getAccountedBytes() {
        return segmentBytes + sideFileBytes();
    }

    public long getCapacityBytes() {
        return capacityBytes;
    }

    @TestOnly
    public int getEffectiveSharersForTesting() {
        return effectiveSharers;
    }

    /**
     * The declared upper bound on senders that charge this budget at once. A
     * strict transaction pins its segments until the server commits it, and trim
     * cannot release them, so all sharers may pin segments at the same time: a
     * sender sizes a strict transaction that spans segments against its share of
     * the capacity (using the larger of this value and the rings currently
     * registered on this budget), or the transactions of several senders could
     * fill the budget together and leave each other's commits no room.
     */
    public int getMaxSharers() {
        return maxSharers;
    }

    public synchronized long getSegmentBytes() {
        return segmentBytes;
    }

    public long getSideFileBytes() {
        return sideFileBytes();
    }

    synchronized void addSideFileGauge(LongSupplier gauge) {
        LongSupplier[] current = sideFileGauges;
        LongSupplier[] next = Arrays.copyOf(current, current.length + 1);
        next[current.length] = gauge;
        sideFileGauges = next;
    }

    /**
     * Charges {@code bytes} unconditionally: segments created under the liveness
     * floor.
     */
    synchronized void charge(long bytes) {
        segmentBytes += bytes;
    }

    /**
     * Reverses a ring's registration and its remaining segment bytes. Paired
     * with {@link #registerRing(long)} under {@link SegmentManager#deregister}.
     */
    synchronized void deregisterRing(long bytes) {
        segmentBytes -= bytes;
        registeredRings--;
        assert registeredRings >= 0 : "deregistered more rings than registered";
        int next = Math.max(maxSharers, registeredRings);
        if (effectiveSharers != next) {
            effectiveSharers = next;
        }
    }

    /**
     * Larger of {@link #getMaxSharers()} and the rings currently registered on
     * this budget. Wait-free: written only under this monitor when the live
     * count crosses {@code maxSharers}.
     */
    int effectiveSharers() {
        return effectiveSharers;
    }

    /**
     * Registers a ring and charges the segment bytes it already owns (initial
     * active or recovered segments). Paired with {@link #deregisterRing(long)}
     * under {@link SegmentManager#register}.
     */
    synchronized void registerRing(long bytes) {
        segmentBytes += bytes;
        registeredRings++;
        if (registeredRings > maxSharers) {
            effectiveSharers = registeredRings;
        }
    }

    synchronized void release(long bytes) {
        segmentBytes -= bytes;
    }

    // Identity, not equals(): each registration hands in its own gauge instance.
    synchronized void removeSideFileGauge(LongSupplier gauge) {
        LongSupplier[] current = sideFileGauges;
        int n = current.length;
        for (int i = 0; i < n; i++) {
            if (current[i] == gauge) {
                if (n == 1) {
                    sideFileGauges = EMPTY_GAUGES;
                } else {
                    LongSupplier[] next = new LongSupplier[n - 1];
                    System.arraycopy(current, 0, next, 0, i);
                    System.arraycopy(current, i + 1, next, i, n - i - 1);
                    sideFileGauges = next;
                }
                return;
            }
        }
    }

    /**
     * Charges {@code bytes} if they fit under the capacity together with
     * everything already charged and the live side-file bytes. Check and charge
     * are one atomic step, so rings sharing the budget can never both take its
     * last free segment.
     */
    synchronized boolean tryCharge(long bytes) {
        if (segmentBytes + sideFileBytes() + bytes > capacityBytes) {
            return false;
        }
        segmentBytes += bytes;
        return true;
    }

    private long sideFileBytes() {
        LongSupplier[] gauges = sideFileGauges;
        int n = gauges.length;
        if (n == 0) {
            return 0L;
        }
        long total = 0L;
        for (int i = 0; i < n; i++) {
            total += gauges[i].getAsLong();
        }
        return total;
    }
}
