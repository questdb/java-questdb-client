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

package io.questdb.client.test.cutlass.qwp.client.sf.cursor;

import io.questdb.client.cutlass.qwp.client.sf.cursor.AckWatermark;
import io.questdb.client.cutlass.qwp.client.sf.cursor.CursorSendEngine;
import io.questdb.client.cutlass.qwp.client.sf.cursor.MmapSegment;
import io.questdb.client.cutlass.qwp.client.sf.cursor.MmapSegmentException;
import io.questdb.client.cutlass.qwp.client.sf.cursor.SegmentManager;
import io.questdb.client.cutlass.qwp.client.sf.cursor.SegmentRing;
import io.questdb.client.cutlass.qwp.client.sf.cursor.SegmentSource;
import io.questdb.client.cutlass.qwp.protocol.QwpConstants;
import io.questdb.client.std.FilesFacade;
import io.questdb.client.std.MemoryTag;
import io.questdb.client.std.Unsafe;
import io.questdb.client.test.tools.DelegatingFilesFacade;
import io.questdb.client.test.tools.TestUtils;
import org.junit.Test;

import java.lang.management.ManagementFactory;
import java.lang.management.ThreadMXBean;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.nio.file.Files;
import java.nio.file.Paths;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertTrue;
import static org.junit.Assert.fail;

public class SegmentManagerPeriodicSyncTest {

    @Test
    public void testConcurrentTrimAckedAndOrphanTailRetirementSerializesWatermarkSyncAndPreservesBarrier()
            throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            final long intervalNanos = 100L;
            final long segmentSize = 4096L;
            final int payloadLen = 512;
            long deferred = Unsafe.malloc(payloadLen, MemoryTag.NATIVE_DEFAULT);
            long commit = Unsafe.malloc(payloadLen, MemoryTag.NATIVE_DEFAULT);
            long rollback = Unsafe.malloc(QwpConstants.HEADER_SIZE, MemoryTag.NATIVE_DEFAULT);
            try {
                Unsafe.getUnsafe().setMemory(deferred, payloadLen, (byte) 0);
                Unsafe.getUnsafe().putInt(deferred, QwpConstants.MAGIC_MESSAGE);
                Unsafe.getUnsafe().putByte(deferred + QwpConstants.HEADER_OFFSET_FLAGS, QwpConstants.FLAG_DEFER_COMMIT);
                Unsafe.getUnsafe().setMemory(commit, payloadLen, (byte) 0);
                Unsafe.getUnsafe().putInt(commit, QwpConstants.MAGIC_MESSAGE);
                Unsafe.getUnsafe().setMemory(rollback, QwpConstants.HEADER_SIZE, (byte) 0);
                Unsafe.getUnsafe().putInt(rollback, QwpConstants.MAGIC_MESSAGE);
                Unsafe.getUnsafe().putByte(rollback + QwpConstants.HEADER_OFFSET_FLAGS, QwpConstants.ROLLBACK_FRAME_FLAGS);

                String dir = TestUtils.createTmpDir("qdb-wm-race-");
                try {
                    // Session 1: write deferred frames across 2 segments (segment 0 sealed, segment 1 active)
                    // with no commit or rollback frame, leaving a multi-segment orphaned deferred tail.
                    long orphanTip;
                    try (CursorSendEngine s1 = new CursorSendEngine(dir, segmentSize)) {
                        int n = 0;
                        while (s1.activeSegment().baseSeq() == 0L) {
                            s1.appendBlocking(deferred, payloadLen);
                            n++;
                        }
                        s1.appendBlocking(deferred, payloadLen);
                        orphanTip = n;
                        s1.activeSegment().syncPublished();
                    }

                    AtomicInteger wmFd = new AtomicInteger(-1);
                    AtomicBoolean isInsideWmSync = new AtomicBoolean();
                    AtomicBoolean isOverlapObserved = new AtomicBoolean();
                    AtomicInteger wmFsyncFailures = new AtomicInteger();
                    AtomicBoolean isHoldingFirstWmMsync = new AtomicBoolean(false);
                    AtomicReference<Thread> firstWmThread = new AtomicReference<>();
                    CountDownLatch firstWmEntered = new CountDownLatch(1);
                    CountDownLatch releaseFirstWm = new CountDownLatch(1);
                    AtomicBoolean isWmFsyncFailureArmed = new AtomicBoolean(false);
                    AtomicInteger wmMlockCalls = new AtomicInteger();

                    FilesFacade ff = new DelegatingFilesFacade() {
                        @Override
                        public int fsync(int fd) {
                            if (fd >= 0 && fd == wmFd.get() && isWmFsyncFailureArmed.get()) {
                                wmFsyncFailures.incrementAndGet();
                                return -1;
                            }
                            return super.fsync(fd);
                        }

                        @Override
                        public int mlock(long addr, long len) {
                            if (len == AckWatermark.FILE_SIZE) {
                                wmMlockCalls.incrementAndGet();
                            }
                            return 0;
                        }

                        @Override
                        public int msync(long addr, long len, boolean async) {
                            if (len == AckWatermark.FILE_SIZE) {
                                if (!isInsideWmSync.compareAndSet(false, true)) {
                                    isOverlapObserved.set(true);
                                }
                                try {
                                    if (isHoldingFirstWmMsync.compareAndSet(true, false)) {
                                        firstWmThread.set(Thread.currentThread());
                                        firstWmEntered.countDown();
                                        try {
                                            releaseFirstWm.await(5, TimeUnit.SECONDS);
                                        } catch (InterruptedException e) {
                                            Thread.currentThread().interrupt();
                                        }
                                    }
                                    return super.msync(addr, len, async);
                                } finally {
                                    isInsideWmSync.set(false);
                                }
                            }
                            return super.msync(addr, len, async);
                        }

                        @Override
                        public int munlock(long addr, long len) {
                            return 0;
                        }

                        @Override
                        public int openCleanRW(String path) {
                            int fd = super.openCleanRW(path);
                            if (path.endsWith(AckWatermark.FILE_NAME)) {
                                wmFd.set(fd);
                            }
                            return fd;
                        }

                        @Override
                        public int openRW(String path) {
                            int fd = super.openRW(path);
                            if (path.endsWith(AckWatermark.FILE_NAME)) {
                                wmFd.set(fd);
                            }
                            return fd;
                        }
                    };

                    AtomicLong ticks = new AtomicLong();
                    SegmentManager mgr = new SegmentManager(segmentSize, segmentSize * 4L, ff, ticks::get);
                    AtomicReference<Thread> mgrWorker = new AtomicReference<>();
                    CountDownLatch trimReachedAfterAck = new CountDownLatch(1);
                    try (CursorSendEngine recovered = new CursorSendEngine(dir, segmentSize, mgr, intervalNanos)) {
                        assertEquals(orphanTip, recovered.recoveredOrphanTipFsn());
                        assertTrue(recovered.isRecoveredOrphanTailBarrierPending());

                        mgr.setBeforeTrimSyncHook(() -> {
                            mgrWorker.compareAndSet(null, Thread.currentThread());
                            if (recovered.ackedFsn() >= orphanTip) {
                                trimReachedAfterAck.countDown();
                            }
                        });
                        mgr.start();

                        // Arm watermark fsync failure and pause whichever thread enters AckWatermark.sync()
                        // first so trimAcked() and retireRecoveredOrphanTailIfReady() contend on syncLock.
                        isWmFsyncFailureArmed.set(true);
                        isHoldingFirstWmMsync.set(true);

                        AtomicReference<Throwable> retireErr = new AtomicReference<>();
                        Thread ioThread = new Thread(() -> {
                            try {
                                assertTrue(recovered.retireRecoveredOrphanTailIfReady());
                            } catch (Throwable t) {
                                retireErr.set(t);
                            }
                        }, "retire-io-thread");
                        try {
                            ioThread.start();
                            assertTrue("watermark sync was not reached", firstWmEntered.await(5, TimeUnit.SECONDS));
                            assertTrue("SegmentManager worker did not reach trimAcked after acknowledge",
                                    trimReachedAfterAck.await(5, TimeUnit.SECONDS));
                            Thread contender = firstWmThread.get() == ioThread ? mgrWorker.get() : ioThread;
                            assertTrue("contending thread reference missing", contender != null);
                            long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
                            while (contender.getState() != Thread.State.BLOCKED && !isOverlapObserved.get()) {
                                if (System.nanoTime() > deadline) {
                                    fail("contending thread did not block on AckWatermark.syncLock; state="
                                            + contender.getState());
                                }
                                Thread.yield();
                            }
                        } finally {
                            releaseFirstWm.countDown();
                            ioThread.join(5_000);
                        }

                        // Wait for both retireRecoveredOrphanTailIfReady() and trimAcked() to finish sync().
                        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
                        while (wmFsyncFailures.get() < 2) {
                            if (System.nanoTime() > deadline) {
                                fail("expected both threads to run watermark fsync; failures=" + wmFsyncFailures.get());
                            }
                            Thread.yield();
                        }

                        assertNull(retireErr.get());
                        assertFalse("AckWatermark.sync() must serialize trimAcked and orphan-tail retirement",
                                isOverlapObserved.get());
                        assertTrue("AckWatermark.sync() must mlock on both callers", wmMlockCalls.get() >= 2);
                        assertTrue("both callers must observe watermark fsync failure", wmFsyncFailures.get() >= 2);
                        assertTrue("barrier must stay pending when watermark fsync failed so next append writes [R]",
                                recovered.isRecoveredOrphanTailBarrierPending());

                        // Disarm fault for clean close; verify appending [R] + commit preserves orphan separation.
                        isWmFsyncFailureArmed.set(false);
                        recovered.appendBlocking(rollback, QwpConstants.HEADER_SIZE);
                        recovered.clearRecoveredOrphanTailBarrierPending();
                        long commitFsn = recovered.appendBlocking(commit, payloadLen);
                        assertEquals(orphanTip + 2L, commitFsn);
                    } finally {
                        mgr.close();
                    }
                } finally {
                    TestUtils.removeTmpDirRec(dir);
                }
            } finally {
                Unsafe.free(deferred, payloadLen, MemoryTag.NATIVE_DEFAULT);
                Unsafe.free(commit, payloadLen, MemoryTag.NATIVE_DEFAULT);
                Unsafe.free(rollback, QwpConstants.HEADER_SIZE, MemoryTag.NATIVE_DEFAULT);
            }
        });
    }

    @Test
    public void testDeadlineAndFailurePropagation() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            final long intervalNanos = 100L;
            final long segmentSize = 4096L;
            AtomicLong ticks = new AtomicLong();
            CountingFilesFacade filesFacade = new CountingFilesFacade();
            String dir = TestUtils.createTmpDir("qdb-periodic-manager-");
            long payload = Unsafe.malloc(16, MemoryTag.NATIVE_DEFAULT);
            SegmentManager manager = null;
            SegmentRing ring = null;
            try {
                MmapSegment active = MmapSegment.create(
                        filesFacade, dir + "/active.sfa", 0L, segmentSize);
                ring = new SegmentRing(active, segmentSize);
                QueueSegmentSource.install(ring, MmapSegment.create(
                        filesFacade, dir + "/spare.sfa", 1L, segmentSize));
                assertEquals(0L, ring.appendOrFsn(payload, 16));

                manager = new SegmentManager(
                        segmentSize,
                        segmentSize * 4L,
                        filesFacade,
                        ticks::get);
                manager.register(ring, dir, null, intervalNanos);

                manager.serviceRingForTesting(ring);
                assertTrue(active.isPublishedDurable());
                assertEquals(1, filesFacade.msyncCalls);
                assertEquals(1, filesFacade.fsyncCalls);

                assertEquals(1L, ring.appendOrFsn(payload, 16));
                ticks.set(intervalNanos - 1L);
                manager.serviceRingForTesting(ring);
                assertEquals("checkpoint ran before its deadline", 1, filesFacade.msyncCalls);
                assertEquals("checkpoint ran before its deadline", 1, filesFacade.fsyncCalls);

                ticks.set(intervalNanos);
                manager.serviceRingForTesting(ring);
                assertEquals(2, filesFacade.msyncCalls);
                assertEquals(2, filesFacade.fsyncCalls);

                assertEquals(2L, ring.appendOrFsn(payload, 16));
                filesFacade.isFsyncFailureEnabled = true;
                ticks.set(intervalNanos * 2L);
                manager.serviceRingForTesting(ring);
                assertEquals(3, filesFacade.msyncCalls);
                assertEquals(3, filesFacade.fsyncCalls);
                try {
                    ring.appendOrFsn(payload, 16);
                    fail("expected manager data-sync failure to reach the producer");
                } catch (MmapSegmentException expected) {
                    assertTrue(expected.getMessage().contains("sync segment file"));
                }
                assertEquals("failed append must not enter the ring", 2L, ring.publishedFsn());
            } finally {
                if (manager != null && ring != null) {
                    manager.deregister(ring);
                }
                if (ring != null) {
                    ring.close();
                }
                if (manager != null) {
                    manager.close();
                }
                Unsafe.free(payload, 16, MemoryTag.NATIVE_DEFAULT);
                TestUtils.removeTmpDir(dir);
            }
        });
    }

    @Test
    public void testRotationGateDefersRotationUntilPredecessorDurable() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            // The PERIODIC-mode rotation gate (requestSyncBeforeRotation):
            // rotation must NOT seal a predecessor whose published range is
            // not yet durable. This is the exact gate commit 88d6b792
            // accidentally shipped neutralized (`return false; // MUTANT`)
            // with the whole suite staying green -- this test is the mutant
            // killer. Three independent kill points:
            //   1. the rotating append must return BACKPRESSURE_NO_SPARE
            //      while the predecessor is non-durable (a neutralized gate
            //      rotates immediately and returns the FSN);
            //   2. the gate's sync request must run the barrier on the very
            //      next service pass BEFORE the interval deadline (a gate
            //      that fails to set syncRequested leaves the pass idle);
            //   3. after the barrier, the retried append must rotate.
            final long intervalNanos = 100L;
            // Exactly two 16-byte frames fit: header 24 + 2 * (8 + 16) = 72.
            final long segmentSize = MmapSegment.HEADER_SIZE
                    + 2 * (MmapSegment.FRAME_HEADER_SIZE + 16);
            AtomicLong ticks = new AtomicLong();
            CountingFilesFacade filesFacade = new CountingFilesFacade();
            String dir = TestUtils.createTmpDir("qdb-periodic-gate-");
            long payload = Unsafe.malloc(16, MemoryTag.NATIVE_DEFAULT);
            SegmentManager manager = null;
            SegmentRing ring = null;
            try {
                MmapSegment active = MmapSegment.create(
                        filesFacade, dir + "/active.sfa", 0L, segmentSize);
                ring = new SegmentRing(active, segmentSize);
                QueueSegmentSource.install(ring, MmapSegment.create(
                        filesFacade, dir + "/spare.sfa", 2L, segmentSize));
                manager = new SegmentManager(
                        segmentSize,
                        segmentSize * 4L,
                        filesFacade,
                        ticks::get);
                manager.register(ring, dir, null, intervalNanos);

                assertEquals(0L, ring.appendOrFsn(payload, 16));
                manager.serviceRingForTesting(ring);
                assertTrue("first pass must leave the active durable", active.isPublishedDurable());
                assertEquals(1, filesFacade.msyncCalls);
                assertEquals(1, filesFacade.fsyncCalls);

                // Fill the segment; the second frame is published but NOT
                // yet durable.
                assertEquals(1L, ring.appendOrFsn(payload, 16));
                assertTrue("segment must be full", active.isFull());
                assertTrue("published range must be ahead of the durable cursor",
                        !active.isPublishedDurable());

                // Kill point 1: the gate must refuse to rotate and
                // backpressure the producer instead. A spare IS installed,
                // so this return can only come from the durability gate.
                assertEquals("rotation must be deferred while the predecessor's "
                                + "published range is not durable",
                        SegmentRing.BACKPRESSURE_NO_SPARE, ring.appendOrFsn(payload, 16));

                // Kill point 2: the deadline (tick 100) has NOT been
                // reached, so this pass runs the barrier only because the
                // gate requested it.
                manager.serviceRingForTesting(ring);
                assertEquals("gate-requested barrier must run before the deadline",
                        2, filesFacade.msyncCalls);
                assertEquals("gate-requested barrier must run before the deadline",
                        2, filesFacade.fsyncCalls);
                assertTrue(active.isPublishedDurable());

                // Kill point 3: with the predecessor durable the retried
                // append rotates into the spare.
                assertEquals(2L, ring.appendOrFsn(payload, 16));
                assertEquals(1, ring.getSealedSegments().size());
                assertEquals(2L, ring.getActive().baseSeq());
            } finally {
                if (manager != null && ring != null) {
                    manager.deregister(ring);
                }
                if (ring != null) {
                    ring.close();
                }
                if (manager != null) {
                    manager.close();
                }
                Unsafe.free(payload, 16, MemoryTag.NATIVE_DEFAULT);
                TestUtils.removeTmpDir(dir);
            }
        });
    }

    @Test
    public void testSyncPassStopsAtFirstFailureThenRetryCoversAllSegments() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            // servicePeriodicSync barriers every LIVE segment (sealed first,
            // active last) and aborts at the first failure. With >= 2
            // non-durable segments a mid-pass failure must skip the later
            // segments, latch the producer, and the healed retry must cover
            // EVERY segment before the latch clears. Recovered segments are
            // the deterministic way to hold two non-durable live segments:
            // recovery constructs them with durableCursor at the header, and
            // syncPublished() skips already-durable segments.
            final long intervalNanos = 100L;
            final long segmentSize = MmapSegment.HEADER_SIZE
                    + 2 * (MmapSegment.FRAME_HEADER_SIZE + 16);
            AtomicLong ticks = new AtomicLong();
            CountingFilesFacade filesFacade = new CountingFilesFacade();
            String dir = TestUtils.createTmpDir("qdb-periodic-multiseg-");
            long payload = Unsafe.malloc(16, MemoryTag.NATIVE_DEFAULT);
            SegmentManager manager = null;
            SegmentRing ring = null;
            try {
                // Sealed chain member (full: FSNs 0..1) + active (FSN 2).
                try (MmapSegment s0 = MmapSegment.create(
                        filesFacade, dir + "/r0.sfa", 0L, segmentSize)) {
                    s0.tryAppend(payload, 16);
                    s0.tryAppend(payload, 16);
                    s0.msync();
                }
                try (MmapSegment s1 = MmapSegment.create(
                        filesFacade, dir + "/r1.sfa", 2L, segmentSize)) {
                    s1.tryAppend(payload, 16);
                    s1.msync();
                }
                ring = SegmentRing.openExisting(filesFacade, dir, segmentSize);
                assertTrue(ring != null);
                assertEquals(1, ring.getSealedSegments().size());
                // Pre-install the hot spare so the service pass does not
                // provision one mid-test: its header write would pollute the
                // exact barrier-call accounting below.
                QueueSegmentSource.install(ring, MmapSegment.create(
                        filesFacade, dir + "/spare.sfa", 3L, segmentSize));

                manager = new SegmentManager(
                        segmentSize,
                        segmentSize * 8L,
                        filesFacade,
                        ticks::get);
                manager.register(ring, dir, null, intervalNanos);

                // First pass with the disk failing: the sealed member's
                // barrier is attempted first (msync succeeds, fsync fails)
                // and the pass must STOP there -- the active's barrier must
                // not run after a failure.
                int msyncBefore = filesFacade.msyncCalls;
                int fsyncBefore = filesFacade.fsyncCalls;
                filesFacade.isFsyncFailureEnabled = true;
                manager.serviceRingForTesting(ring);
                assertEquals("only the first (sealed) segment's barrier may be attempted",
                        msyncBefore + 1, filesFacade.msyncCalls);
                assertEquals("the pass must abort at the first fsync failure",
                        fsyncBefore + 1, filesFacade.fsyncCalls);
                try {
                    ring.appendOrFsn(payload, 16);
                    fail("mid-pass barrier failure must latch the producer");
                } catch (MmapSegmentException expected) {
                    assertTrue(expected.getMessage().contains("sync segment file"));
                }

                // Heal. The retry (scheduled at now + min(interval, 1s))
                // must cover BOTH segments -- the one that failed and the
                // one the aborted pass never reached -- before unlatching.
                filesFacade.isFsyncFailureEnabled = false;
                msyncBefore = filesFacade.msyncCalls;
                fsyncBefore = filesFacade.fsyncCalls;
                ticks.set(intervalNanos);
                manager.serviceRingForTesting(ring);
                assertEquals("the healed retry must barrier every live segment",
                        msyncBefore + 2, filesFacade.msyncCalls);
                assertEquals("the healed retry must barrier every live segment",
                        fsyncBefore + 2, filesFacade.fsyncCalls);
                assertEquals("producer must resume once the pass covered all segments",
                        3L, ring.appendOrFsn(payload, 16));
            } finally {
                if (manager != null && ring != null) {
                    manager.deregister(ring);
                }
                if (ring != null) {
                    ring.close();
                }
                if (manager != null) {
                    manager.close();
                }
                Unsafe.free(payload, 16, MemoryTag.NATIVE_DEFAULT);
                TestUtils.removeTmpDir(dir);
            }
        });
    }

    @Test
    public void testPeriodicFrontierSkipsSealedPrefixOnceDurable() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            // Recovery resumes a non-durable sealed segment (durableCursor at
            // the header) plus a non-durable active. The first periodic copy
            // must offer BOTH -- the sealed one still needs a barrier. Once a
            // pass has made them durable, the durability frontier advances and
            // later copies must offer ONLY the active: the proven-durable
            // sealed prefix is never re-copied/re-scanned under the ring
            // monitor. This guards the O(1)-steady-state contract that
            // replaced the old O(live-sealed) copyLiveSegmentsForSync pass.
            final long intervalNanos = 100L;
            final long segmentSize = MmapSegment.HEADER_SIZE
                    + 2 * (MmapSegment.FRAME_HEADER_SIZE + 16);
            AtomicLong ticks = new AtomicLong();
            CountingFilesFacade filesFacade = new CountingFilesFacade();
            String dir = TestUtils.createTmpDir("qdb-periodic-frontier-");
            long payload = Unsafe.malloc(16, MemoryTag.NATIVE_DEFAULT);
            SegmentManager manager = null;
            SegmentRing ring = null;
            try {
                // Sealed chain member (full: FSNs 0..1) + active (FSN 2).
                try (MmapSegment s0 = MmapSegment.create(
                        filesFacade, dir + "/r0.sfa", 0L, segmentSize)) {
                    s0.tryAppend(payload, 16);
                    s0.tryAppend(payload, 16);
                    s0.msync();
                }
                try (MmapSegment s1 = MmapSegment.create(
                        filesFacade, dir + "/r1.sfa", 2L, segmentSize)) {
                    s1.tryAppend(payload, 16);
                    s1.msync();
                }
                ring = SegmentRing.openExisting(filesFacade, dir, segmentSize);
                assertTrue(ring != null);
                assertEquals(1, ring.getSealedSegments().size());

                manager = new SegmentManager(
                        segmentSize,
                        segmentSize * 8L,
                        filesFacade,
                        ticks::get);
                manager.register(ring, dir, null, intervalNanos);

                // Before any successful barrier the recovered sealed segment is
                // non-durable, so the frontier cannot advance past it: the copy
                // must offer sealed + active.
                assertEquals("non-durable recovered sealed segment must be offered for sync",
                        2, ring.pendingSyncSegmentCountForTest());

                // Run the pass (enablePeriodicSync requested it): both segments
                // are barriered and become durable.
                manager.serviceRingForTesting(ring);

                // The sealed segment is still live (nothing ACKed, so no trim)
                // but now durable, so the frontier skips it: only the active is
                // offered. count == 1 with a still-present sealed segment proves
                // the skip.
                assertEquals("durable sealed segment must remain live (no trim without ACKs)",
                        1, ring.getSealedSegments().size());
                assertEquals("durable sealed prefix must be skipped by the periodic copy",
                        1, ring.pendingSyncSegmentCountForTest());
                // Idempotent: re-running the frontier advance changes nothing.
                assertEquals(1, ring.pendingSyncSegmentCountForTest());
            } finally {
                if (manager != null && ring != null) {
                    manager.deregister(ring);
                }
                if (ring != null) {
                    ring.close();
                }
                if (manager != null) {
                    manager.close();
                }
                Unsafe.free(payload, 16, MemoryTag.NATIVE_DEFAULT);
                TestUtils.removeTmpDir(dir);
            }
        });
    }

    @Test
    public void testTransientSyncFailureClearsOnNextSuccess() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            final long intervalNanos = 100L;
            final long segmentSize = 4096L;
            AtomicLong ticks = new AtomicLong();
            CountingFilesFacade filesFacade = new CountingFilesFacade();
            String dir = TestUtils.createTmpDir("qdb-periodic-recovery-");
            long payload = Unsafe.malloc(16, MemoryTag.NATIVE_DEFAULT);
            SegmentManager manager = null;
            SegmentRing ring = null;
            try {
                MmapSegment active = MmapSegment.create(
                        filesFacade, dir + "/active.sfa", 0L, segmentSize);
                ring = new SegmentRing(active, segmentSize);
                QueueSegmentSource.install(ring, MmapSegment.create(
                        filesFacade, dir + "/spare.sfa", 1L, segmentSize));
                assertEquals(0L, ring.appendOrFsn(payload, 16));

                manager = new SegmentManager(
                        segmentSize,
                        segmentSize * 4L,
                        filesFacade,
                        ticks::get);
                manager.register(ring, dir, null, intervalNanos);

                // First tick: initial sync succeeds.
                manager.serviceRingForTesting(ring);
                assertTrue(active.isPublishedDurable());

                // One transient fsync failure on the next periodic barrier.
                assertEquals(1L, ring.appendOrFsn(payload, 16));
                filesFacade.isFsyncFailureEnabled = true;
                ticks.set(intervalNanos);
                manager.serviceRingForTesting(ring);
                try {
                    ring.appendOrFsn(payload, 16);
                    fail("expected the failed data sync to reach the producer");
                } catch (MmapSegmentException expected) {
                    assertTrue(expected.getMessage().contains("sync segment file"));
                }
                assertEquals("failed append must not enter the ring", 1L, ring.publishedFsn());

                // Disk recovers; the manager's retry (scheduled at
                // now + min(interval, 1s)) succeeds on the next tick.
                filesFacade.isFsyncFailureEnabled = false;
                ticks.set(intervalNanos * 2L);
                int msyncBefore = filesFacade.msyncCalls;
                int fsyncBefore = filesFacade.fsyncCalls;
                manager.serviceRingForTesting(ring);
                assertTrue("retry barrier must have run msync", filesFacade.msyncCalls > msyncBefore);
                assertTrue("retry barrier must have run fsync", filesFacade.fsyncCalls > fsyncBefore);

                // A transient failure must not brick the producer: the retry
                // covered the published range, so appends resume.
                assertEquals(2L, ring.appendOrFsn(payload, 16));
                assertEquals(2L, ring.publishedFsn());
            } finally {
                if (manager != null && ring != null) {
                    manager.deregister(ring);
                }
                if (ring != null) {
                    ring.close();
                }
                if (manager != null) {
                    manager.close();
                }
                Unsafe.free(payload, 16, MemoryTag.NATIVE_DEFAULT);
                TestUtils.removeTmpDir(dir);
            }
        });
    }

    @Test
    public void testBarrierPinsPublishedRangeAndUnpinsOnSuccess() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            final long segmentSize = 4096L;
            CountingFilesFacade filesFacade = new CountingFilesFacade();
            String dir = TestUtils.createTmpDir("qdb-periodic-pin-");
            long payload = Unsafe.malloc(16, MemoryTag.NATIVE_DEFAULT);
            SegmentRing ring = null;
            try {
                MmapSegment active = MmapSegment.create(
                        filesFacade, dir + "/active.sfa", 0L, segmentSize);
                ring = new SegmentRing(active, segmentSize);
                assertEquals(0L, ring.appendOrFsn(payload, 16));

                active.syncPublished();

                assertEquals("barrier must pin the not-yet-durable range", 1, filesFacade.mlockCalls);
                assertEquals("successful barrier must release the pin", 1, filesFacade.munlockCalls);
                // durableCursor starts at HEADER_SIZE, which aligns down to
                // page 0, so the pin covers [0, published).
                assertEquals("pin must cover the whole not-yet-durable range",
                        active.publishedOffset(), filesFacade.lastMlockLen);
                assertEquals("success path must not re-dirty", 0L, active.redirtyPassesForTest());
                assertTrue(active.isPublishedDurable());
            } finally {
                if (ring != null) {
                    ring.close();
                }
                Unsafe.free(payload, 16, MemoryTag.NATIVE_DEFAULT);
                TestUtils.removeTmpDir(dir);
            }
        });
    }

    @Test
    public void testFailedBarrierRedirtiesUnderPinBeforeUnlock() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            final long segmentSize = 4096L;
            CountingFilesFacade filesFacade = new CountingFilesFacade();
            String dir = TestUtils.createTmpDir("qdb-periodic-redirty-");
            long payload = Unsafe.malloc(16, MemoryTag.NATIVE_DEFAULT);
            SegmentRing ring = null;
            try {
                MmapSegment active = MmapSegment.create(
                        filesFacade, dir + "/active.sfa", 0L, segmentSize);
                ring = new SegmentRing(active, segmentSize);
                assertEquals(0L, ring.appendOrFsn(payload, 16));

                long[] redirtyAtUnlock = new long[1];
                filesFacade.onMunlock = () -> redirtyAtUnlock[0] = active.redirtyPassesForTest();
                filesFacade.isFsyncFailureEnabled = true;
                try {
                    active.syncPublished();
                    fail("expected the fsync failure to surface");
                } catch (MmapSegmentException expected) {
                    assertTrue(expected.getMessage().contains("sync segment file"));
                }

                assertEquals("failed barrier must re-dirty the covered range",
                        1L, active.redirtyPassesForTest());
                assertEquals("failed barrier must still release the pin", 1, filesFacade.munlockCalls);
                assertEquals("re-dirty must happen BEFORE the pin is released",
                        1L, redirtyAtUnlock[0]);
                assertFalse("failed barrier must not advance durability", active.isPublishedDurable());
            } finally {
                if (ring != null) {
                    ring.close();
                }
                Unsafe.free(payload, 16, MemoryTag.NATIVE_DEFAULT);
                TestUtils.removeTmpDir(dir);
            }
        });
    }

    @Test
    public void testConsumedErrorRetryClearsLatchOnlyOverRedirtiedPages() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            final long intervalNanos = 100L;
            final long segmentSize = 4096L;
            AtomicLong ticks = new AtomicLong();
            CountingFilesFacade filesFacade = new CountingFilesFacade();
            String dir = TestUtils.createTmpDir("qdb-periodic-fsyncgate-");
            long payload = Unsafe.malloc(16, MemoryTag.NATIVE_DEFAULT);
            SegmentManager manager = null;
            SegmentRing ring = null;
            try {
                MmapSegment active = MmapSegment.create(
                        filesFacade, dir + "/active.sfa", 0L, segmentSize);
                ring = new SegmentRing(active, segmentSize);
                QueueSegmentSource.install(ring, MmapSegment.create(
                        filesFacade, dir + "/spare.sfa", 1L, segmentSize));
                assertEquals(0L, ring.appendOrFsn(payload, 16));

                manager = new SegmentManager(
                        segmentSize,
                        segmentSize * 4L,
                        filesFacade,
                        ticks::get);
                manager.register(ring, dir, null, intervalNanos);

                // First tick: initial sync genuinely succeeds.
                manager.serviceRingForTesting(ring);
                assertTrue(active.isPublishedDurable());

                // fsyncgate model: the next barrier's fsync fails once; from
                // then on the facade behaves like the real kernel after EIO --
                // pages clean, error consumed -- returning 0 from msync/fsync
                // WITHOUT persisting anything.
                assertEquals(1L, ring.appendOrFsn(payload, 16));
                filesFacade.isFsyncGateModeEnabled = true;
                ticks.set(intervalNanos);
                manager.serviceRingForTesting(ring);
                try {
                    ring.appendOrFsn(payload, 16);
                    fail("expected the failed data sync to latch the producer");
                } catch (MmapSegmentException expected) {
                }
                assertEquals("the failed barrier must have re-dirtied its range before any vacuous retry",
                        1L, active.redirtyPassesForTest());

                // Retry pass: the facade's vacuous 0 is backed by genuinely
                // re-dirtied pages, so unlatching is honest. Without the
                // re-dirty (the C-1 mutant) this scenario is exactly the
                // unsound clear: latch gone, durableCursor advanced, nothing
                // persisted and no dirty page left for any future barrier.
                ticks.set(intervalNanos * 2L);
                manager.serviceRingForTesting(ring);
                assertTrue(active.isPublishedDurable());
                assertEquals("producer must resume after the covered retry",
                        2L, ring.appendOrFsn(payload, 16));
            } finally {
                if (manager != null && ring != null) {
                    manager.deregister(ring);
                }
                if (ring != null) {
                    ring.close();
                }
                if (manager != null) {
                    manager.close();
                }
                Unsafe.free(payload, 16, MemoryTag.NATIVE_DEFAULT);
                TestUtils.removeTmpDir(dir);
            }
        });
    }

    @Test
    public void testMlockRefusalDegradesWithoutAffectingBarrier() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            final long segmentSize = 4096L;
            CountingFilesFacade filesFacade = new CountingFilesFacade();
            filesFacade.isMlockRefusalEnabled = true;
            String dir = TestUtils.createTmpDir("qdb-periodic-mlock-refusal-");
            long payload = Unsafe.malloc(16, MemoryTag.NATIVE_DEFAULT);
            SegmentRing ring = null;
            try {
                MmapSegment active = MmapSegment.create(
                        filesFacade, dir + "/active.sfa", 0L, segmentSize);
                ring = new SegmentRing(active, segmentSize);
                assertEquals(0L, ring.appendOrFsn(payload, 16));

                int msyncBefore = filesFacade.msyncCalls;
                int fsyncBefore = filesFacade.fsyncCalls;
                active.syncPublished();

                assertEquals("refused pin must not skip the mapping barrier",
                        msyncBefore + 1, filesFacade.msyncCalls);
                assertEquals("refused pin must not skip the fd barrier",
                        fsyncBefore + 1, filesFacade.fsyncCalls);
                assertEquals(1, filesFacade.mlockCalls);
                assertEquals("a refused pin must not be unlocked", 0, filesFacade.munlockCalls);
                assertTrue("refusal must not affect the barrier outcome", active.isPublishedDurable());
                assertEquals(0L, active.redirtyPassesForTest());
                assertEquals("producer must remain unaffected", 1L, ring.appendOrFsn(payload, 16));
            } finally {
                if (ring != null) {
                    ring.close();
                }
                Unsafe.free(payload, 16, MemoryTag.NATIVE_DEFAULT);
                TestUtils.removeTmpDir(dir);
            }
        });
    }

    @Test
    public void testAppendIfSpaceAvailablePeriodicSyncDeadlineRotationCapAndOversize() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            final long segmentSize = MmapSegment.HEADER_SIZE
                    + 2L * (MmapSegment.FRAME_HEADER_SIZE + 16L);
            final long syncIntervalNanos = TimeUnit.SECONDS.toNanos(60L);
            final AtomicReference<Throwable> auxErr = new AtomicReference<>();
            long payload = Unsafe.malloc(16, MemoryTag.NATIVE_DEFAULT);
            try {
                long oversize = Unsafe.malloc(segmentSize, MemoryTag.NATIVE_DEFAULT);
                try {
                    // 1) Fresh engine FSN 0 + ioWakeup, wedged periodic deadline (normal and
                    //    interrupted CPU pacing), and PAYLOAD_TOO_LARGE.
                    String dir1 = TestUtils.createTmpDir("qdb-periodic-ifspace-deadline-");
                    try {
                        CountDownLatch releaseShort = new CountDownLatch(1);
                        CursorSendEngine shortEngine = new CursorSendEngine(
                                dir1,
                                segmentSize,
                                segmentSize * 2L,
                                TimeUnit.MILLISECONDS.toNanos(200L),
                                syncIntervalNanos
                        );
                        try {
                            AtomicInteger wakeups = new AtomicInteger();
                            shortEngine.setIoWakeup(wakeups::incrementAndGet);
                            SegmentManager shortMgr = shortEngine.getManagerForTesting();
                            wedgeManagerWorker(shortMgr, releaseShort, auxErr);

                            assertEquals(0L, shortEngine.appendIfSpaceAvailable(payload, 16));
                            assertEquals(1, wakeups.get());
                            assertEquals(1L, shortEngine.appendBlocking(payload, 16));
                            assertFalse("active segment must be non-durable while worker is wedged",
                                    shortEngine.activeSegment().isPublishedDurable());

                            long startNs = System.nanoTime();
                            assertEquals(SegmentRing.BACKPRESSURE_NO_SPARE, shortEngine.appendIfSpaceAvailable(payload, 16));
                            long elapsedMs = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - startNs);
                            assertTrue("must wait out periodic durability deadline [elapsedMs=" + elapsedMs + ']',
                                    elapsedMs >= 150L);
                            assertEquals(1L, shortEngine.publishedFsn());

                            ThreadMXBean threads = ManagementFactory.getThreadMXBean();
                            boolean isCpuSupported = threads.isCurrentThreadCpuTimeSupported();
                            Thread.currentThread().interrupt();
                            try {
                                long cpuBefore = isCpuSupported ? threads.getCurrentThreadCpuTime() : 0L;
                                long intStartNs = System.nanoTime();
                                assertEquals(SegmentRing.BACKPRESSURE_NO_SPARE, shortEngine.appendIfSpaceAvailable(payload, 16));
                                long intElapsedNs = System.nanoTime() - intStartNs;
                                long cpuUsedNs = isCpuSupported ? threads.getCurrentThreadCpuTime() - cpuBefore : 0L;
                                assertTrue("interrupted caller must still pace until deadline [elapsedMs="
                                                + TimeUnit.NANOSECONDS.toMillis(intElapsedNs) + ']',
                                        intElapsedNs >= TimeUnit.MILLISECONDS.toNanos(150L));
                                if (isCpuSupported) {
                                    assertTrue("interrupted wait must pace rather than busy-spin [cpuMs="
                                                    + TimeUnit.NANOSECONDS.toMillis(cpuUsedNs) + ", wallMs="
                                                    + TimeUnit.NANOSECONDS.toMillis(intElapsedNs) + ']',
                                            cpuUsedNs < intElapsedNs / 2L);
                                }
                                assertTrue("interrupt status must be preserved on return", Thread.interrupted());
                            } finally {
                                Thread.interrupted();
                            }

                            shortMgr.setBeforeTrimSyncHook(null);
                            releaseShort.countDown();

                            try {
                                shortEngine.appendIfSpaceAvailable(oversize, (int) segmentSize);
                                fail("expected PAYLOAD_TOO_LARGE");
                            } catch (MmapSegmentException expected) {
                                assertTrue(expected.getMessage().contains("payload too large for segment"));
                            }
                        } finally {
                            releaseShort.countDown();
                            shortEngine.close();
                        }
                    } finally {
                        TestUtils.removeTmpDirRec(dir1);
                    }

                    // 2) Worker released mid-wait: appendIfSpaceAvailable waits for periodic barrier,
                    //    rotates into segment 2, and durable cap-full returns immediately.
                    String dir2 = TestUtils.createTmpDir("qdb-periodic-ifspace-rot-");
                    try {
                        CountDownLatch releaseLong = new CountDownLatch(1);
                        CountDownLatch releaseCap = new CountDownLatch(1);
                        Thread releaser = null;
                        CursorSendEngine longEngine = new CursorSendEngine(
                                dir2,
                                segmentSize,
                                segmentSize * 2L,
                                TimeUnit.SECONDS.toNanos(5L),
                                syncIntervalNanos
                        );
                        try {
                            SegmentManager longMgr = longEngine.getManagerForTesting();
                            wedgeManagerWorker(longMgr, releaseLong, auxErr);

                            assertEquals(0L, longEngine.appendBlocking(payload, 16));
                            assertEquals(1L, longEngine.appendBlocking(payload, 16));
                            assertFalse(longEngine.activeSegment().isPublishedDurable());

                            releaser = new Thread(() -> {
                                try {
                                    Thread.sleep(25L);
                                } catch (InterruptedException ignored) {
                                    Thread.currentThread().interrupt();
                                } finally {
                                    longMgr.setBeforeTrimSyncHook(null);
                                    releaseLong.countDown();
                                }
                            }, "periodic-ifspace-releaser");
                            releaser.start();

                            assertEquals(2L, longEngine.appendIfSpaceAvailable(payload, 16));
                            assertEquals(2L, longEngine.activeSegment().baseSeq());

                            assertEquals(3L, longEngine.appendBlocking(payload, 16));
                            wedgeManagerWorker(longMgr, releaseCap, auxErr);
                            longEngine.activeSegment().syncPublished();
                            assertTrue(longEngine.activeSegment().isPublishedDurable());

                            long capStartNs = System.nanoTime();
                            assertEquals(SegmentRing.BACKPRESSURE_NO_SPARE, longEngine.appendIfSpaceAvailable(payload, 16));
                            long capElapsedMs = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - capStartNs);
                            assertTrue("durable cap-full ring must not stall [capElapsedMs=" + capElapsedMs + ']',
                                    capElapsedMs < 1_000L);
                            longMgr.setBeforeTrimSyncHook(null);
                            releaseCap.countDown();
                        } finally {
                            releaseLong.countDown();
                            releaseCap.countDown();
                            if (releaser != null) {
                                releaser.join(5_000L);
                            }
                            longEngine.close();
                        }
                    } finally {
                        TestUtils.removeTmpDirRec(dir2);
                    }

                    // 3) In-flight worker prefetch holding the last budget slot: appendIfSpaceAvailable
                    //    must wait for installPrefetch() and rotate instead of returning BACKPRESSURE_NO_SPARE.
                    String dir3 = TestUtils.createTmpDir("qdb-periodic-ifspace-prefetch-");
                    try {
                        final int prefetchPayloadLen = 4_000;
                        final long prefetchSegSize = MmapSegment.HEADER_SIZE
                                + 2L * (MmapSegment.FRAME_HEADER_SIZE + prefetchPayloadLen);
                        long prefetchPayload = Unsafe.malloc(prefetchPayloadLen, MemoryTag.NATIVE_DEFAULT);
                        try {
                            CountDownLatch prefetchPaused = new CountDownLatch(1);
                            CountDownLatch releasePrefetch = new CountDownLatch(1);
                            // Allow 3 segments plus side-file headroom, never 4 segments.
                            CursorSendEngine prefetchEngine = new CursorSendEngine(
                                    dir3,
                                    prefetchSegSize,
                                    prefetchSegSize * 3L + 4_096L,
                                    TimeUnit.SECONDS.toNanos(5L),
                                    0L
                            );
                            SegmentRing prefetchRing = prefetchEngine.getRingForTesting();
                            SegmentSource originalSource = prefetchRing.getSegmentSourceForTesting();
                            try {
                                SegmentManager mgr = prefetchEngine.getManagerForTesting();
                                mgr.setBeforePrefetchInstallHook(() -> {
                                    prefetchPaused.countDown();
                                    try {
                                        if (!releasePrefetch.await(10, TimeUnit.SECONDS)) {
                                            auxErr.compareAndSet(null, new AssertionError("prefetch not released"));
                                        }
                                    } catch (Throwable t) {
                                        auxErr.compareAndSet(null, t);
                                    }
                                });
                                // Fill seg 0 (2 frames), rotate into seg 1 (triggers prefetch for seg 2,
                                // which takes the 3rd and last budget slot and pauses before installPrefetch).
                                assertEquals(0L, prefetchEngine.appendBlocking(prefetchPayload, prefetchPayloadLen));
                                assertEquals(1L, prefetchEngine.appendBlocking(prefetchPayload, prefetchPayloadLen));
                                assertEquals(2L, prefetchEngine.appendBlocking(prefetchPayload, prefetchPayloadLen));
                                assertEquals(3L, prefetchEngine.appendBlocking(prefetchPayload, prefetchPayloadLen));
                                assertTrue("prefetch never reached pause hook", prefetchPaused.await(5, TimeUnit.SECONDS));

                                // Release the paused worker deterministically only after appendIfSpaceAvailable
                                // has actually observed a null rotation attempt while prefetch is in flight.
                                AtomicInteger nullReturns = new AtomicInteger();
                                prefetchRing.setSegmentSource(new SegmentSource() {
                                    @Override
                                    public void close() {
                                        originalSource.close();
                                    }

                                    @Override
                                    public void discard(MmapSegment segment) {
                                        originalSource.discard(segment);
                                    }

                                    @Override
                                    public long heldBytes() {
                                        return originalSource.heldBytes();
                                    }

                                    @Override
                                    public boolean isProvisionInFlight() {
                                        return originalSource.isProvisionInFlight();
                                    }

                                    @Override
                                    public MmapSegment next(long baseSeq) {
                                        MmapSegment seg = originalSource.next(baseSeq);
                                        if (seg == null && nullReturns.incrementAndGet() == 1) {
                                            mgr.setBeforePrefetchInstallHook(null);
                                            releasePrefetch.countDown();
                                        }
                                        return seg;
                                    }

                                    @Override
                                    public void rotated() {
                                        originalSource.rotated();
                                    }
                                });

                                assertEquals(4L, prefetchEngine.appendIfSpaceAvailable(prefetchPayload, prefetchPayloadLen));
                                assertEquals(4L, prefetchEngine.activeSegment().baseSeq());
                                assertTrue("appendIfSpaceAvailable must retry after observing in-flight prefetch",
                                        nullReturns.get() >= 1);
                            } finally {
                                releasePrefetch.countDown();
                                prefetchRing.setSegmentSource(originalSource);
                                prefetchEngine.close();
                            }
                        } finally {
                            Unsafe.free(prefetchPayload, prefetchPayloadLen, MemoryTag.NATIVE_DEFAULT);
                        }
                    } finally {
                        TestUtils.removeTmpDirRec(dir3);
                    }

                    if (auxErr.get() != null) {
                        throw new AssertionError(auxErr.get());
                    }
                } finally {
                    Unsafe.free(oversize, segmentSize, MemoryTag.NATIVE_DEFAULT);
                }
            } finally {
                Unsafe.free(payload, 16, MemoryTag.NATIVE_DEFAULT);
            }
        });
    }

    @Test
    public void testAppendIfSpaceAvailableWaitsWhenSpareProvisionFlipsDuringAppend() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            final long segmentSize = MmapSegment.HEADER_SIZE + 2L * (MmapSegment.FRAME_HEADER_SIZE + 16L);
            long payload = Unsafe.malloc(16, MemoryTag.NATIVE_DEFAULT);
            try {
                Unsafe.getUnsafe().setMemory(payload, 16, (byte) 5);
                for (boolean isInitiallyInFlight : new boolean[]{true, false}) {
                    String dir = TestUtils.createTmpDir("qdb-ifspace-flip-");
                    try {
                        AtomicLong ticks = new AtomicLong();
                        CountingFilesFacade ff = new CountingFilesFacade();
                        SegmentManager mgr = new SegmentManager(segmentSize, segmentSize * 8L, ff, ticks::get);
                        try {
                            CursorSendEngine engine = new CursorSendEngine(dir, segmentSize, mgr, 0L);
                            SegmentRing ring = engine.getRingForTesting();
                            SegmentSource original = ring.getSegmentSourceForTesting();
                            try {
                                assertEquals(0L, engine.appendBlocking(payload, 16));
                                assertEquals(1L, engine.appendBlocking(payload, 16));

                                AtomicBoolean inFlight = new AtomicBoolean(isInitiallyInFlight);
                                AtomicInteger nextCalls = new AtomicInteger();
                                ring.setSegmentSource(new SegmentSource() {
                                    @Override
                                    public void close() {
                                        original.close();
                                    }

                                    @Override
                                    public void discard(MmapSegment segment) {
                                        original.discard(segment);
                                    }

                                    @Override
                                    public long heldBytes() {
                                        return original.heldBytes();
                                    }

                                    @Override
                                    public boolean isProvisionInFlight() {
                                        return inFlight.get();
                                    }

                                    @Override
                                    public MmapSegment next(long baseSeq) {
                                        if (nextCalls.incrementAndGet() == 1) {
                                            inFlight.set(!isInitiallyInFlight);
                                            return null;
                                        }
                                        inFlight.set(false);
                                        return original.next(baseSeq);
                                    }

                                    @Override
                                    public void rotated() {
                                        original.rotated();
                                    }
                                });

                                assertEquals("initialInFlight=" + isInitiallyInFlight,
                                        2L, engine.appendIfSpaceAvailable(payload, 16));
                                assertEquals(2, nextCalls.get());
                            } finally {
                                ring.setSegmentSource(original);
                                engine.close();
                            }
                        } finally {
                            mgr.close();
                        }
                    } finally {
                        TestUtils.removeTmpDirRec(dir);
                    }
                }
            } finally {
                Unsafe.free(payload, 16, MemoryTag.NATIVE_DEFAULT);
            }
        });
    }

    @Test
    public void testMarkRollbackVersionRedirtiesAndSerializesWithPeriodicSync() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            final long intervalNanos = 100L;
            final long segmentSize = 16 * 1024L;
            final int dataLen = 5000; // spans page 0 and page 1
            long data = Unsafe.malloc(dataLen, MemoryTag.NATIVE_DEFAULT);
            long rollback = Unsafe.malloc(QwpConstants.HEADER_SIZE, MemoryTag.NATIVE_DEFAULT);
            try {
                Unsafe.getUnsafe().setMemory(data, dataLen, (byte) 0x5A);
                Unsafe.getUnsafe().putInt(data, QwpConstants.MAGIC_MESSAGE);
                Unsafe.getUnsafe().putByte(data + QwpConstants.HEADER_OFFSET_FLAGS, QwpConstants.FLAG_DEFER_COMMIT);
                Unsafe.getUnsafe().setMemory(rollback, QwpConstants.HEADER_SIZE, (byte) 0);
                Unsafe.getUnsafe().putInt(rollback, QwpConstants.MAGIC_MESSAGE);
                Unsafe.getUnsafe().putByte(rollback + QwpConstants.HEADER_OFFSET_FLAGS, QwpConstants.ROLLBACK_FRAME_FLAGS);

                // 1) Sequential fsyncgate: markRollbackVersion() failure must re-dirty [0, published)
                //    so periodic syncPublished() does not lose unpersisted data frames, and transient
                //    recovery lets both syncPublished() and the retried rollback succeed.
                String dir1 = TestUtils.createTmpDir("qdb-rollback-fsyncgate-seq-");
                try {
                    AtomicLong ticks = new AtomicLong();
                    CountingFilesFacade ff = new CountingFilesFacade();
                    SegmentManager mgr = new SegmentManager(segmentSize, segmentSize * 4L, ff, ticks::get);
                    try (CursorSendEngine engine = new CursorSendEngine(dir1, segmentSize, mgr, intervalNanos)) {
                        assertEquals(0L, engine.appendBlocking(data, dataLen));
                        MmapSegment active = engine.activeSegment();
                        assertFalse(active.isPublishedDurable());

                        ff.isFsyncFailureEnabled = true;
                        try {
                            engine.appendBlocking(rollback, QwpConstants.HEADER_SIZE);
                            fail("markRollbackVersion must fail when fsync fails");
                        } catch (MmapSegmentException expected) {
                            assertTrue(expected.getMessage(), expected.getMessage().contains("could not sync segment header"));
                        }
                        assertEquals("markRollbackVersion failure must re-dirty [0, published)",
                                1L, active.redirtyPassesForTest());
                        assertTrue("mlock range must cover published data, not only header",
                                ff.lastMlockLen >= dataLen);
                        assertFalse("durableCursor must not advance on failed rollback header sync",
                                active.isPublishedDurable());
                        assertEquals("rollback frame must not be written on failed header sync",
                                0L, engine.publishedFsn());

                        // Periodic sync under persistent disk fault must still fail and latch durabilityFailure.
                        ticks.set(intervalNanos);
                        mgr.serviceRingForTesting(engine.getRingForTesting());
                        assertEquals(2L, active.redirtyPassesForTest());
                        assertFalse(active.isPublishedDurable());
                        try {
                            engine.checkDurability();
                            fail("durability failure must be latched");
                        } catch (MmapSegmentException expected) {
                            // expected
                        }

                        // Once disk recovers, periodic sync clears durabilityFailure and retry succeeds.
                        ff.isFsyncFailureEnabled = false;
                        ticks.addAndGet(intervalNanos);
                        mgr.serviceRingForTesting(engine.getRingForTesting());
                        assertTrue(active.isPublishedDurable());
                        engine.checkDurability();
                        assertEquals(1L, engine.appendBlocking(rollback, QwpConstants.HEADER_SIZE));
                        assertEquals(MmapSegment.VERSION_ROLLBACK, active.version());
                    } finally {
                        mgr.close();
                    }
                } finally {
                    TestUtils.removeTmpDirRec(dir1);
                }

                // 2) Concurrent serialization: while syncPublished() holds syncLock inside msync,
                //    producer markRollbackVersion() must block until syncPublished() completes rather
                //    than racing a second fsync(fd) on the same live fd.
                String dir2 = TestUtils.createTmpDir("qdb-rollback-fsyncgate-conc-");
                try {
                    AtomicLong ticks = new AtomicLong();
                    CountingFilesFacade ff = new CountingFilesFacade();
                    SegmentManager mgr = new SegmentManager(segmentSize, segmentSize * 4L, ff, ticks::get);
                    try (CursorSendEngine engine = new CursorSendEngine(dir2, segmentSize, mgr, intervalNanos)) {
                        assertEquals(0L, engine.appendBlocking(data, dataLen));
                        MmapSegment active = engine.activeSegment();

                        CountDownLatch enteredMsync = new CountDownLatch(1);
                        CountDownLatch releaseMsync = new CountDownLatch(1);
                        AtomicBoolean isConcurrentMsync = new AtomicBoolean(false);
                        AtomicBoolean isInsideSync = new AtomicBoolean(false);
                        ff.onMsync = () -> {
                            if (!isInsideSync.compareAndSet(false, true)) {
                                isConcurrentMsync.set(true);
                                return;
                            }
                            try {
                                if (enteredMsync.getCount() > 0) {
                                    enteredMsync.countDown();
                                    try {
                                        releaseMsync.await(5, TimeUnit.SECONDS);
                                    } catch (InterruptedException e) {
                                        Thread.currentThread().interrupt();
                                    }
                                }
                            } finally {
                                isInsideSync.set(false);
                            }
                        };

                        AtomicReference<Throwable> syncErr = new AtomicReference<>();
                        Thread worker = new Thread(() -> {
                            try {
                                active.syncPublished();
                            } catch (Throwable t) {
                                syncErr.set(t);
                            }
                        });
                        AtomicReference<Throwable> producerErr = new AtomicReference<>();
                        AtomicLong rollbackFsn = new AtomicLong(-1L);
                        CountDownLatch producerDone = new CountDownLatch(1);
                        Thread producer = new Thread(() -> {
                            try {
                                rollbackFsn.set(engine.appendBlocking(rollback, QwpConstants.HEADER_SIZE));
                            } catch (Throwable t) {
                                producerErr.set(t);
                            } finally {
                                producerDone.countDown();
                            }
                        });
                        try {
                            worker.start();
                            assertTrue("syncPublished did not reach msync", enteredMsync.await(5, TimeUnit.SECONDS));

                            producer.start();
                            // Producer must wait behind syncLock while syncPublished is in flight.
                            assertFalse("markRollbackVersion must wait for in-flight syncPublished",
                                    producerDone.await(50, TimeUnit.MILLISECONDS));
                        } finally {
                            releaseMsync.countDown();
                            ff.onMsync = null;
                            worker.join(5_000);
                            producer.join(5_000);
                        }

                        assertNull(syncErr.get());
                        assertNull(producerErr.get());
                        assertFalse("syncPublished and markRollbackVersion must never overlap on fd",
                                isConcurrentMsync.get());
                        assertEquals(1L, rollbackFsn.get());
                        // Data frame 0 is durable; newly appended rollback frame 1 awaits the next periodic sync.
                        assertFalse(active.isPublishedDurable());
                        assertEquals(active.publishedOffset(), active.syncPublished());
                        assertTrue(active.isPublishedDurable());
                        assertEquals(MmapSegment.VERSION_ROLLBACK, active.version());
                    } finally {
                        mgr.close();
                    }
                } finally {
                    TestUtils.removeTmpDirRec(dir2);
                }
            } finally {
                Unsafe.free(data, dataLen, MemoryTag.NATIVE_DEFAULT);
                Unsafe.free(rollback, QwpConstants.HEADER_SIZE, MemoryTag.NATIVE_DEFAULT);
            }
        });
    }

    @Test
    public void testPeriodicCloseAndOrphanTailRetirementSyncAckWatermark() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            final long intervalNanos = 100L;
            final long segmentSize = 4096L;
            long deferred = Unsafe.malloc(QwpConstants.HEADER_SIZE, MemoryTag.NATIVE_DEFAULT);
            try {
                Unsafe.getUnsafe().setMemory(deferred, QwpConstants.HEADER_SIZE, (byte) 0);
                Unsafe.getUnsafe().putInt(deferred, QwpConstants.MAGIC_MESSAGE);
                Unsafe.getUnsafe().putByte(deferred + QwpConstants.HEADER_OFFSET_FLAGS, QwpConstants.FLAG_DEFER_COMMIT);

                // 1) Non-drained periodic close syncs watermark + slot dir when ackedFsn >= 0 (including 0),
                //    and retains the slot flock for retry when fsyncDir fails.
                for (boolean isFsyncDirFailing : new boolean[]{false, true}) {
                    String dir1 = TestUtils.createTmpDir("qdb-periodic-wm-close-");
                    try {
                        AtomicLong ticks = new AtomicLong();
                        CountingFilesFacade ff = new CountingFilesFacade();
                        SegmentManager mgr = new SegmentManager(segmentSize, segmentSize * 4L, ff, ticks::get);
                        try {
                            CursorSendEngine engine = new CursorSendEngine(dir1, segmentSize, mgr, intervalNanos);
                            if (isFsyncDirFailing) {
                                // Own the explicit close() retry synchronously so the shared background
                                // flock-release retry driver cannot race teardown or leak into later tests.
                                CursorSendEngine.setFlockReleaseRetryThreadFactory(task -> {
                                    throw new IllegalStateException("retry driver disabled for explicit close retry test");
                                });
                            }
                            try {
                                assertEquals(0L, engine.appendBlocking(deferred, QwpConstants.HEADER_SIZE));
                                assertEquals(1L, engine.appendBlocking(deferred, QwpConstants.HEADER_SIZE));
                                assertTrue(engine.acknowledge(0L));
                                engine.activeSegment().syncPublished();
                                assertTrue(engine.activeSegment().isPublishedDurable());
                                int msyncBefore = ff.msyncCalls;
                                int fsyncBefore = ff.fsyncCalls;
                                int fsyncDirBefore = ff.fsyncDirCalls;
                                ff.isFsyncDirFailureEnabled = isFsyncDirFailing;
                                if (isFsyncDirFailing) {
                                    try {
                                        engine.close();
                                        fail("non-drained periodic close must throw when fsyncDir fails");
                                    } catch (IllegalStateException expected) {
                                        assertTrue(expected.getMessage(),
                                                expected.getMessage().contains("could not fsync SF slot directory"));
                                    }
                                    assertFalse("slot flock must stay held on failed close dir fsync",
                                            engine.isCloseCompleted());
                                } else {
                                    engine.close();
                                    assertTrue(engine.isCloseCompleted());
                                }
                                assertEquals("non-drained periodic close must msync watermark",
                                        msyncBefore + 1, ff.msyncCalls);
                                assertEquals("non-drained periodic close must fsync watermark",
                                        fsyncBefore + 1, ff.fsyncCalls);
                                assertEquals("non-drained periodic close must fsync slot dir after watermark",
                                        fsyncDirBefore + 1, ff.fsyncDirCalls);
                            } finally {
                                try {
                                    ff.isFsyncDirFailureEnabled = false;
                                    engine.close();
                                    assertTrue("retried close must complete once fsyncDir succeeds",
                                            engine.isCloseCompleted());
                                } finally {
                                    if (isFsyncDirFailing) {
                                        CursorSendEngine.setFlockReleaseRetryThreadFactory(null);
                                    }
                                }
                            }
                        } finally {
                            mgr.close();
                        }
                    } finally {
                        TestUtils.removeTmpDirRec(dir1);
                    }
                }

                // 2) retireRecoveredOrphanTailIfReady() mirrors retired FSN into both watermark ping-pong
                //    slots, syncs watermark + slot dir in both durable and periodic modes, and retains the
                //    rollback barrier if either fsync or fsyncDir fails.
                for (long modeIntervalNanos : new long[]{0L, intervalNanos}) {
                    for (int failMode = 0; failMode < 3; failMode++) {
                        String dir2 = TestUtils.createTmpDir("qdb-periodic-wm-retire-");
                        try {
                            try (CursorSendEngine seed = new CursorSendEngine(dir2, segmentSize)) {
                                assertEquals(0L, seed.appendBlocking(deferred, QwpConstants.HEADER_SIZE));
                            }
                            AtomicLong ticks = new AtomicLong();
                            CountingFilesFacade ff = new CountingFilesFacade();
                            SegmentManager mgr = new SegmentManager(segmentSize, segmentSize * 4L, ff, ticks::get);
                            try {
                                CursorSendEngine recovered = new CursorSendEngine(dir2, segmentSize, mgr, modeIntervalNanos);
                                try {
                                    assertTrue(recovered.isRecoveredOrphanTailBarrierPending());
                                    int fsyncBefore = ff.fsyncCalls;
                                    int fsyncDirBefore = ff.fsyncDirCalls;
                                    ff.isFsyncFailureEnabled = failMode == 1;
                                    ff.isFsyncDirFailureEnabled = failMode == 2;
                                    assertTrue(recovered.retireRecoveredOrphanTailIfReady());
                                    assertEquals(fsyncBefore + 1, ff.fsyncCalls);
                                    assertEquals(failMode == 1 ? fsyncDirBefore : fsyncDirBefore + 1, ff.fsyncDirCalls);
                                    assertEquals(-1L, recovered.recoveredOrphanTipFsn());
                                    assertEquals("barrier must clear only when watermark sync and dir fsync succeed",
                                            failMode != 0, recovered.isRecoveredOrphanTailBarrierPending());
                                    if (failMode == 0) {
                                        byte[] wm = Files.readAllBytes(Paths.get(dir2, AckWatermark.FILE_NAME));
                                        ByteBuffer bb = ByteBuffer.wrap(wm).order(ByteOrder.LITTLE_ENDIAN);
                                        assertTrue("slot 0 must hold valid generation", bb.getLong(8) > 0L);
                                        assertTrue("slot 1 must hold valid generation", bb.getLong(4_096 + 8) > 0L);
                                        assertEquals("slot 0 must hold retired FSN", 0L, bb.getLong(16));
                                        assertEquals("slot 1 must hold retired FSN", 0L, bb.getLong(4_096 + 16));
                                    }
                                } finally {
                                    ff.isFsyncFailureEnabled = false;
                                    ff.isFsyncDirFailureEnabled = false;
                                    recovered.close();
                                }
                            } finally {
                                mgr.close();
                            }
                        } finally {
                            TestUtils.removeTmpDirRec(dir2);
                        }
                    }
                }
            } finally {
                Unsafe.free(deferred, QwpConstants.HEADER_SIZE, MemoryTag.NATIVE_DEFAULT);
            }
        });
    }

    private static void wedgeManagerWorker(
            SegmentManager mgr,
            CountDownLatch release,
            AtomicReference<Throwable> auxErr
    ) throws InterruptedException {
        CountDownLatch wedged = new CountDownLatch(1);
        mgr.setBeforeTrimSyncHook(() -> {
            wedged.countDown();
            try {
                if (!release.await(10, TimeUnit.SECONDS)) {
                    auxErr.compareAndSet(null, new AssertionError("manager worker not released"));
                }
            } catch (Throwable t) {
                auxErr.compareAndSet(null, t);
            }
        });
        mgr.wakeWorker();
        assertTrue("manager worker never wedged", wedged.await(5, TimeUnit.SECONDS));
    }

    private static final class CountingFilesFacade implements FilesFacade {
        private volatile boolean isFsyncDirFailureEnabled;
        private volatile boolean isFsyncFailureEnabled;
        // fsyncgate model: the first fsync fails; afterwards every msync and
        // fsync returns 0 WITHOUT delegating to the real syscall -- the
        // kernel-accurate shape of a vacuous retry after a consumed EIO
        // (clean pages, seen errseq cursor).
        private volatile boolean isFsyncGateModeEnabled;
        private volatile boolean fsyncGateErrorConsumed;
        private boolean isMlockRefusalEnabled;
        private volatile int fsyncCalls;
        private volatile int fsyncDirCalls;
        private volatile int msyncCalls;
        private int mlockCalls;
        private int munlockCalls;
        private long lastMlockLen;
        private volatile Runnable onMsync;
        private Runnable onMunlock;

        @Override
        public boolean allocate(int fd, long size) {
            return INSTANCE.allocate(fd, size);
        }

        @Override
        public long allocNativePath(String path) {
            return INSTANCE.allocNativePath(path);
        }

        @Override
        public int close(int fd) {
            return INSTANCE.close(fd);
        }

        @Override
        public boolean exists(String path) {
            return INSTANCE.exists(path);
        }

        @Override
        public void findClose(long findPtr) {
            INSTANCE.findClose(findPtr);
        }

        @Override
        public long findFirst(String dir) {
            return INSTANCE.findFirst(dir);
        }

        @Override
        public long findName(long findPtr) {
            return INSTANCE.findName(findPtr);
        }

        @Override
        public int findNext(long findPtr) {
            return INSTANCE.findNext(findPtr);
        }

        @Override
        public int findType(long findPtr) {
            return INSTANCE.findType(findPtr);
        }

        @Override
        public void freeNativePath(long pathPtr) {
            INSTANCE.freeNativePath(pathPtr);
        }

        @Override
        public int fsync(int fd) {
            fsyncCalls++;
            if (isFsyncGateModeEnabled) {
                if (!fsyncGateErrorConsumed) {
                    fsyncGateErrorConsumed = true;
                    return -1;
                }
                return 0;
            }
            return isFsyncFailureEnabled ? -1 : INSTANCE.fsync(fd);
        }

        @Override
        public int fsyncDir(String path) {
            fsyncDirCalls++;
            return isFsyncDirFailureEnabled ? -1 : INSTANCE.fsyncDir(path);
        }

        @Override
        public long length(int fd) {
            return INSTANCE.length(fd);
        }

        @Override
        public long length(String path) {
            return INSTANCE.length(path);
        }

        @Override
        public long length(long pathPtr) {
            return INSTANCE.length(pathPtr);
        }

        @Override
        public int lock(int fd) {
            return INSTANCE.lock(fd);
        }

        @Override
        public int mkdir(String path, int mode) {
            return INSTANCE.mkdir(path, mode);
        }

        @Override
        public int mlock(long addr, long len) {
            mlockCalls++;
            lastMlockLen = len;
            return isMlockRefusalEnabled ? -1 : 0;
        }

        @Override
        public int msync(long addr, long len, boolean async) {
            msyncCalls++;
            Runnable hook = onMsync;
            if (hook != null) {
                hook.run();
            }
            if (isFsyncGateModeEnabled && fsyncGateErrorConsumed) {
                // consumed-error semantics: no dirty pages, seen errseq -> 0
                return 0;
            }
            return INSTANCE.msync(addr, len, async);
        }

        @Override
        public int munlock(long addr, long len) {
            munlockCalls++;
            Runnable hook = onMunlock;
            if (hook != null) {
                hook.run();
            }
            return 0;
        }

        @Override
        public int openCleanRW(String path) {
            return INSTANCE.openCleanRW(path);
        }

        @Override
        public int openCleanRW(long pathPtr) {
            return INSTANCE.openCleanRW(pathPtr);
        }

        @Override
        public int openRW(String path) {
            return INSTANCE.openRW(path);
        }

        @Override
        public int openRW(long pathPtr) {
            return INSTANCE.openRW(pathPtr);
        }

        @Override
        public long read(int fd, long addr, long len, long offset) {
            return INSTANCE.read(fd, addr, len, offset);
        }

        @Override
        public boolean remove(String path) {
            return INSTANCE.remove(path);
        }

        @Override
        public boolean remove(long pathPtr) {
            return INSTANCE.remove(pathPtr);
        }

        @Override
        public int rename(String oldPath, String newPath) {
            return INSTANCE.rename(oldPath, newPath);
        }

        @Override
        public boolean truncate(int fd, long size) {
            return INSTANCE.truncate(fd, size);
        }

        @Override
        public long write(int fd, long addr, long len, long offset) {
            return INSTANCE.write(fd, addr, len, offset);
        }
    }
}
