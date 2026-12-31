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

package io.questdb.client.test.cutlass.qwp.client.sf.cursor;

import io.questdb.client.cutlass.qwp.client.sf.cursor.MmapSegment;
import io.questdb.client.cutlass.qwp.client.sf.cursor.SegmentBudget;
import io.questdb.client.cutlass.qwp.client.sf.cursor.SegmentManager;
import io.questdb.client.cutlass.qwp.client.sf.cursor.SegmentRing;
import io.questdb.client.test.tools.TestUtils;
import org.junit.Assert;
import org.junit.Test;

import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.LongSupplier;

/**
 * How many senders a {@link SegmentBudget} is declared for: a sender sizes the
 * strict transactions it accepts against its share of the budget.
 */
public class SegmentBudgetTest {

    private static final long SEGMENT_BYTES = 4096;

    @Test
    public void testCapacityIsValidatedBeforeSharers() {
        assertRejected(0, 0, "capacityBytes must be positive: 0");
        assertRejected(-1, 2, "capacityBytes must be positive: -1");
    }

    @Test
    public void testEffectiveSharersTracksRegisteredRingsAboveMaxSharers() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            // One-argument budget (maxSharers == 1): effectiveSharers stays 1 for one
            // ring, scales up to the live registered count when shared across managers,
            // is unaffected by idempotent repeat deregister, and returns to 1 once
            // siblings leave.
            SegmentBudget oneArg = new SegmentBudget(8 * SEGMENT_BYTES);
            Assert.assertEquals(1, oneArg.getMaxSharers());
            Assert.assertEquals(1, oneArg.getEffectiveSharersForTesting());
            try (SegmentRing r1 = newRing();
                 SegmentRing r2 = newRing();
                 SegmentRing r3 = newRing();
                 SegmentManager m1 = new SegmentManager(SEGMENT_BYTES, oneArg);
                 SegmentManager m2 = new SegmentManager(SEGMENT_BYTES, oneArg);
                 SegmentManager m3 = new SegmentManager(SEGMENT_BYTES, oneArg)) {
                m1.register(r1, null);
                Assert.assertEquals(1, oneArg.getMaxSharers());
                Assert.assertEquals(1, oneArg.getEffectiveSharersForTesting());

                m2.register(r2, null);
                Assert.assertEquals(1, oneArg.getMaxSharers());
                Assert.assertEquals(2, oneArg.getEffectiveSharersForTesting());

                m3.register(r3, null);
                Assert.assertEquals(1, oneArg.getMaxSharers());
                Assert.assertEquals(3, oneArg.getEffectiveSharersForTesting());

                m2.deregister(r2);
                Assert.assertEquals(2, oneArg.getEffectiveSharersForTesting());
                // Idempotent: a second deregister must not decrement again.
                m2.deregister(r2);
                Assert.assertEquals(2, oneArg.getEffectiveSharersForTesting());

                m3.deregister(r3);
                Assert.assertEquals(1, oneArg.getEffectiveSharersForTesting());

                m1.deregister(r1);
                Assert.assertEquals(1, oneArg.getEffectiveSharersForTesting());
                Assert.assertEquals(0, oneArg.getSegmentBytes());
            }

            // Declared maxSharers == 2 acts as a floor while <= 2 rings are registered,
            // and yields to the live count once a third ring registers.
            SegmentBudget twoArg = new SegmentBudget(8 * SEGMENT_BYTES, 2);
            Assert.assertEquals(2, twoArg.getMaxSharers());
            Assert.assertEquals(2, twoArg.getEffectiveSharersForTesting());
            try (SegmentRing r1 = newRing();
                 SegmentRing r2 = newRing();
                 SegmentRing r3 = newRing();
                 SegmentManager m1 = new SegmentManager(SEGMENT_BYTES, twoArg);
                 SegmentManager m2 = new SegmentManager(SEGMENT_BYTES, twoArg);
                 SegmentManager m3 = new SegmentManager(SEGMENT_BYTES, twoArg)) {
                m1.register(r1, null);
                Assert.assertEquals(2, twoArg.getEffectiveSharersForTesting());
                m2.register(r2, null);
                Assert.assertEquals(2, twoArg.getEffectiveSharersForTesting());
                m3.register(r3, null);
                Assert.assertEquals(2, twoArg.getMaxSharers());
                Assert.assertEquals(3, twoArg.getEffectiveSharersForTesting());

                m3.deregister(r3);
                Assert.assertEquals(2, twoArg.getEffectiveSharersForTesting());
                m2.deregister(r2);
                Assert.assertEquals(2, twoArg.getEffectiveSharersForTesting());
                m1.deregister(r1);
                Assert.assertEquals(2, twoArg.getEffectiveSharersForTesting());
                Assert.assertEquals(0, twoArg.getSegmentBytes());
            }
        });
    }

    @Test
    public void testMaxSharersDefaultsToOne() {
        // A budget built for one sender, as every sender built on its own gets.
        Assert.assertEquals(1, new SegmentBudget(1).getMaxSharers());
        Assert.assertEquals(1, new SegmentBudget(Long.MAX_VALUE).getMaxSharers());
    }

    @Test
    public void testMaxSharersIsKept() {
        Assert.assertEquals(1, new SegmentBudget(1024, 1).getMaxSharers());
        Assert.assertEquals(2, new SegmentBudget(1024, 2).getMaxSharers());
        Assert.assertEquals(Integer.MAX_VALUE, new SegmentBudget(1024, Integer.MAX_VALUE).getMaxSharers());
    }

    @Test
    public void testMaxSharersMustBePositive() {
        assertRejected(1024, 0, "maxSharers must be positive: 0");
        assertRejected(1024, -1, "maxSharers must be positive: -1");
        assertRejected(1024, Integer.MIN_VALUE, "maxSharers must be positive: " + Integer.MIN_VALUE);
    }

    @Test
    public void testSideFileBytesWaitFreeSnapshotTracksRegisterAndDeregister() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            SegmentBudget budget = new SegmentBudget(16 * SEGMENT_BYTES, 4);
            Assert.assertEquals(0L, budget.getSideFileBytes());

            AtomicLong g1Bytes = new AtomicLong(100L);
            AtomicLong g2Bytes = new AtomicLong(250L);
            LongSupplier g1 = g1Bytes::get;
            LongSupplier g2 = g2Bytes::get;

            try (SegmentRing r1 = newRing();
                 SegmentRing r2 = newRing();
                 SegmentManager m1 = new SegmentManager(SEGMENT_BYTES, budget);
                 SegmentManager m2 = new SegmentManager(SEGMENT_BYTES, budget)) {
                m1.register(r1, null, null, 0L, g1);
                Assert.assertEquals(100L, budget.getSideFileBytes());
                m2.register(r2, null, null, 0L, g2);
                Assert.assertEquals(350L, budget.getSideFileBytes());
                g1Bytes.set(400L);
                Assert.assertEquals(650L, budget.getSideFileBytes());

                // Wait-freedom: getSideFileBytes() must not block when SegmentBudget's monitor is held.
                CountDownLatch lockHeld = new CountDownLatch(1);
                CountDownLatch releaseLock = new CountDownLatch(1);
                AtomicBoolean isReleasedByCaller = new AtomicBoolean(false);
                Thread lockHolder = new Thread(() -> {
                    synchronized (budget) {
                        lockHeld.countDown();
                        try {
                            isReleasedByCaller.set(releaseLock.await(5, TimeUnit.SECONDS));
                        } catch (InterruptedException e) {
                            Thread.currentThread().interrupt();
                        }
                    }
                });
                lockHolder.start();
                try {
                    Assert.assertTrue(lockHeld.await(5, TimeUnit.SECONDS));
                    Assert.assertEquals(650L, budget.getSideFileBytes());
                } finally {
                    releaseLock.countDown();
                    lockHolder.join(5_000);
                }
                Assert.assertTrue("getSideFileBytes() blocked while SegmentBudget monitor was held",
                        isReleasedByCaller.get());

                // Concurrent wait-free reads while rings register/deregister.
                AtomicBoolean isDone = new AtomicBoolean(false);
                AtomicLong readCount = new AtomicLong(0L);
                AtomicReference<Throwable> readerErr = new AtomicReference<>();
                CountDownLatch firstReadDone = new CountDownLatch(1);
                Thread reader = new Thread(() -> {
                    try {
                        do {
                            long bytes = budget.getSideFileBytes();
                            if (bytes != 400L && bytes != 650L) {
                                throw new AssertionError("unexpected sideFileBytes snapshot: " + bytes);
                            }
                            if (readCount.incrementAndGet() == 1L) {
                                firstReadDone.countDown();
                            }
                        } while (!isDone.get());
                    } catch (Throwable t) {
                        readerErr.set(t);
                    } finally {
                        firstReadDone.countDown();
                    }
                });
                reader.start();
                try {
                    Assert.assertTrue(firstReadDone.await(5, TimeUnit.SECONDS));
                    for (int i = 0; i < 50; i++) {
                        m2.deregister(r2);
                        m2.register(r2, null, null, 0L, g2);
                    }
                } finally {
                    isDone.set(true);
                    reader.join(5_000);
                }
                Assert.assertFalse("reader thread must have exited", reader.isAlive());
                Assert.assertNull(readerErr.get());
                Assert.assertTrue("expected concurrent reads", readCount.get() > 0L);

                m1.deregister(r1);
                Assert.assertEquals(250L, budget.getSideFileBytes());
                m2.deregister(r2);
                Assert.assertEquals(0L, budget.getSideFileBytes());
            }
        });
    }

    private static SegmentRing newRing() {
        return new SegmentRing(MmapSegment.createInMemory(0, SEGMENT_BYTES), SEGMENT_BYTES);
    }

    private static void assertRejected(long capacityBytes, int maxSharers, String expectedMessage) {
        try {
            new SegmentBudget(capacityBytes, maxSharers);
            Assert.fail("must reject capacityBytes=" + capacityBytes + ", maxSharers=" + maxSharers);
        } catch (IllegalArgumentException e) {
            Assert.assertEquals(expectedMessage, e.getMessage());
        }
    }
}
