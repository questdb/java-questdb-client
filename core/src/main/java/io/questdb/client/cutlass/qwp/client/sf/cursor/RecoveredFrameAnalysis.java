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

import io.questdb.client.cutlass.qwp.client.GlobalSymbolDictionary;
import io.questdb.client.cutlass.qwp.protocol.QwpConstants;
import io.questdb.client.std.MemoryTag;
import io.questdb.client.std.QuietCloseable;
import io.questdb.client.std.Unsafe;
import io.questdb.client.std.str.Utf8s;

/**
 * Engine-owned result of the one ordered frame walk performed during recovery.
 * It folds commit-boundary detection, delta extrema, gap detection and the raw
 * symbol suffix into the same pass. Running state is checkpointed only at a
 * commit-bearing frame, so a deferred orphan tail can be scanned without ever
 * leaking its metadata or symbols into the committed result.
 */
final class RecoveredFrameAnalysis implements QuietCloseable {

    private static final int MAX_RAW_BYTES = Integer.MAX_VALUE - 8;
    private final long ackedFsn;
    private final int baseline;
    private final boolean isIncludingDeferredTail;
    private long committedBoundaryFsn = -1L;
    private long committedCoverage;
    private boolean committedGap;
    private long committedMaxDeltaEnd;
    private long committedMaxDeltaStart;
    private int committedRawCount;
    private int committedRawLen;
    private long framesVisited;
    // Set when a gap-reset rewinds the raw write cursor, cleared at every commit
    // checkpoint. Still set at finish() => the committed snapshot's bytes were
    // overwritten by an uncommitted tail and must not be published. See finish().
    private boolean hasRewoundSinceCommit;
    private boolean hasUncommittedTailSymbols;
    private boolean isLastFrameRollback;
    private boolean isTailGap;
    private boolean runningGap;
    private boolean runningUnackedGap;
    private long runningMaxDeltaEnd;
    private long runningMaxDeltaStart;
    private long symbolEntriesVisited;
    private long tailCoverage;
    private long tailRunningCoverage;
    private long rawAddr;
    private int rawCapacity;
    private int runningRawCount;
    private int runningRawLen;
    private long runningCoverage;

    RecoveredFrameAnalysis(int baseline, long ackedFsn) {
        this(baseline, ackedFsn, false);
    }

    RecoveredFrameAnalysis(int baseline, long ackedFsn, boolean isIncludingDeferredTail) {
        this.baseline = baseline;
        this.ackedFsn = ackedFsn;
        this.isIncludingDeferredTail = isIncludingDeferredTail;
        this.runningCoverage = baseline;
        this.committedCoverage = baseline;
        this.tailCoverage = baseline;
        this.tailRunningCoverage = baseline;
    }

    void accept(long fsn, long payload, int payloadLen) {
        framesVisited++;
        boolean isQwp = payloadLen >= QwpConstants.HEADER_SIZE
                && payloadLen > QwpConstants.HEADER_OFFSET_FLAGS
                && Unsafe.getUnsafe().getInt(payload) == QwpConstants.MAGIC_MESSAGE;
        byte flags = isQwp
                ? Unsafe.getUnsafe().getByte(payload + QwpConstants.HEADER_OFFSET_FLAGS)
                : 0;
        // Only a positively identified deferred QWP frame can belong to an
        // uncommitted tail. Short, foreign or otherwise non-QWP payloads remain
        // retirement barriers.
        boolean isCommitCheckpoint = !isQwp || (flags & QwpConstants.FLAG_DEFER_COMMIT) == 0;
        if (isQwp && (flags & QwpConstants.FLAG_DELTA_SYMBOL_DICT) != 0) {
            foldDelta(fsn, payload + QwpConstants.HEADER_SIZE, payload + payloadLen, !isCommitCheckpoint);
        }

        isLastFrameRollback = isQwp
                && payloadLen == QwpConstants.HEADER_SIZE
                && flags == QwpConstants.ROLLBACK_FRAME_FLAGS;

        if (isCommitCheckpoint) {
            committedBoundaryFsn = fsn;
            committedMaxDeltaEnd = runningMaxDeltaEnd;
            committedMaxDeltaStart = runningMaxDeltaStart;
        }
        if (isCommitCheckpoint || isIncludingDeferredTail) {
            committedCoverage = runningCoverage;
            committedGap = runningGap;
            committedRawLen = runningRawLen;
            committedRawCount = runningRawCount;
            hasRewoundSinceCommit = false;
            isTailGap = false;
            tailRunningCoverage = committedGap ? baseline : committedCoverage;
        }
    }

    void addDecodedSymbolsTo(GlobalSymbolDictionary target) {
        decodeSymbols(target);
    }

    private void decodeSymbols(GlobalSymbolDictionary target) {
        long p = rawAddr;
        long limit = rawAddr + committedRawLen;
        // UnreplayableSlotException, not IllegalStateException: Sender.build() routes
        // exactly the typed recovery exceptions to slot quarantine. An untyped throw
        // from here escapes build() and re-fails identically on every restart -- the
        // permanent brick quarantine exists to remove. The :238 arm is data-reachable
        // (the suffix cap bounds the recovered dictionary's byte size).
        for (int i = 0; i < committedRawCount; i++) {
            long encoded = readVarint(p, limit);
            if (encoded < 0L) {
                throw new UnreplayableSlotException("malformed cached symbol dictionary suffix");
            }
            int varintLen = (int) (encoded & 7L);
            long symbolLen = encoded >>> 3;
            p += varintLen;
            if (symbolLen > limit - p) {
                throw new UnreplayableSlotException("truncated cached symbol dictionary suffix");
            }
            target.addRecoveredSymbol(Utf8s.stringFromUtf8Bytes(p, p + symbolLen));
            p += symbolLen;
        }
        if (p != limit) {
            throw new UnreplayableSlotException("overfilled cached symbol dictionary suffix");
        }
    }

    int baseline() {
        return baseline;
    }

    long commitBoundaryFsn() {
        return committedBoundaryFsn;
    }

    long coverage() {
        return committedGap ? -1L : committedCoverage;
    }

    long framesVisited() {
        return framesVisited;
    }

    /**
     * Discards native bytes accumulated only while scanning an uncommitted
     * deferred tail. Call exactly once after the ordered recovery walk.
     */
    void finish() {
        if (hasRewoundSinceCommit) {
            // A gap-reset rewound the write cursor after the last commit checkpoint, so
            // the deferred tail has overwritten the bytes committedRawLen/Count still
            // describe. Publishing them would decode the TAIL's entries under the
            // committed ids -- exactly the silent misattribution this analysis exists to
            // prevent. Fail clean instead: no suffix, and a gap so coverage() reports -1
            // and the producer falls back to the persisted prefix (or, when unacked
            // frames depend on the missing ids, quarantines).
            committedRawLen = 0;
            committedRawCount = 0;
            committedGap = true;
        }
        if (!isIncludingDeferredTail && !isTailGap) {
            if (!committedGap && tailRunningCoverage > committedCoverage) {
                hasUncommittedTailSymbols = true;
                tailCoverage = tailRunningCoverage;
            } else if (committedGap && ackedFsn >= committedBoundaryFsn && tailRunningCoverage > baseline) {
                // Every committed frame is already ACKed, and a self-sufficient
                // deferred tail frame (deltaStart == 0) repaired the acked gap:
                // reserve those tail IDs so a new commit appended ahead of tail
                // retirement cannot collide with them on a later crash recovery.
                hasUncommittedTailSymbols = true;
                tailCoverage = tailRunningCoverage;
            } else {
                tailCoverage = committedGap ? -1L : committedCoverage;
            }
        } else {
            tailCoverage = committedGap ? -1L : committedCoverage;
        }
        if (isIncludingDeferredTail || rawCapacity == committedRawLen) {
            return;
        }
        if (committedRawLen == 0) {
            Unsafe.free(rawAddr, rawCapacity, MemoryTag.NATIVE_DEFAULT);
            rawAddr = 0L;
            rawCapacity = 0;
            return;
        }
        rawAddr = Unsafe.realloc(
                rawAddr,
                rawCapacity,
                committedRawLen,
                MemoryTag.NATIVE_DEFAULT);
        rawCapacity = committedRawLen;
    }

    boolean hasUncommittedTailSymbols() {
        return hasUncommittedTailSymbols;
    }

    boolean isLastFrameRollback() {
        return isLastFrameRollback;
    }

    long maxDeltaEnd() {
        return committedMaxDeltaEnd;
    }

    long maxDeltaStart() {
        return committedMaxDeltaStart;
    }

    long rawAddr() {
        return rawAddr;
    }

    int rawCount() {
        return committedRawCount;
    }

    int rawLen() {
        return committedRawLen;
    }

    int rawCapacity() {
        return rawCapacity;
    }

    /**
     * Releases the cached suffix after a foreground producer and its one send
     * loop have both consumed it. Recovery metadata remains available, but the
     * raw entries must not be requested again.
     */
    void releaseRawStorage() {
        if (rawAddr != 0L) {
            Unsafe.free(rawAddr, rawCapacity, MemoryTag.NATIVE_DEFAULT);
            rawAddr = 0L;
            rawCapacity = 0;
        }
        runningRawLen = 0;
        runningRawCount = 0;
        committedRawLen = 0;
        committedRawCount = 0;
    }

    long symbolEntriesVisited() {
        return symbolEntriesVisited;
    }

    long tailCoverage() {
        return tailCoverage;
    }

    @Override
    public void close() {
        releaseRawStorage();
    }

    /**
     * Appends one contiguous run of {@code count} wire entries -- {@code [len][utf8]}
     * repeated, exactly as a delta section carries them -- in a single copy. Callers
     * pass a whole frame's new-symbol suffix at once; see {@link #foldDelta} for why
     * that suffix is always contiguous.
     */
    private void appendRaw(long addr, int len, int count) {
        long required = (long) runningRawLen + len;
        if (required > MAX_RAW_BYTES) {
            throw new UnreplayableSlotException("recovered symbol dictionary suffix exceeds maximum size "
                    + "[required=" + required + ", max=" + MAX_RAW_BYTES + ']');
        }
        if (required > rawCapacity) {
            long newCapacity = Math.max(required, Math.max(4_096L, (long) rawCapacity * 2L));
            if (newCapacity > MAX_RAW_BYTES) {
                newCapacity = MAX_RAW_BYTES;
            }
            rawAddr = Unsafe.realloc(rawAddr, rawCapacity, (int) newCapacity, MemoryTag.NATIVE_DEFAULT);
            rawCapacity = (int) newCapacity;
        }
        Unsafe.getUnsafe().copyMemory(addr, rawAddr + runningRawLen, len);
        runningRawLen += len;
        runningRawCount += count;
    }

    private void applyValidatedTailAdvance(long deltaStart, long deltaEnd, long tailBaseline) {
        if (isTailGap) {
            if (deltaStart == 0L) {
                isTailGap = false;
                tailRunningCoverage = Math.max(tailBaseline, deltaEnd);
            }
        } else if (deltaStart > tailRunningCoverage) {
            isTailGap = true;
        } else if (deltaEnd > tailRunningCoverage) {
            tailRunningCoverage = deltaEnd;
        }
    }

    private void foldDelta(long fsn, long p, long limit, boolean isDeferred) {
        long encodedStart = readVarint(p, limit);
        if (encodedStart < 0L) {
            markGap(fsn);
            if (isDeferred) {
                isTailGap = true;
            }
            return;
        }
        int startLen = (int) (encodedStart & 7L);
        long deltaStart = encodedStart >>> 3;
        p += startLen;
        if (deltaStart > runningMaxDeltaStart) {
            runningMaxDeltaStart = deltaStart;
        }

        long encodedCount = readVarint(p, limit);
        if (encodedCount < 0L) {
            markGap(fsn);
            if (isDeferred) {
                isTailGap = true;
            }
            return;
        }
        int countLen = (int) (encodedCount & 7L);
        long deltaCount = encodedCount >>> 3;
        p += countLen;
        long deltaEnd = deltaCount > Long.MAX_VALUE - deltaStart
                ? Long.MAX_VALUE
                : deltaStart + deltaCount;
        if (deltaEnd > runningMaxDeltaEnd) {
            runningMaxDeltaEnd = deltaEnd;
        }
        long tailBaseline = (committedGap || hasRewoundSinceCommit) ? baseline : committedCoverage;
        if (runningGap) {
            // A full dictionary is a new self-sufficient epoch, but it may only
            // repair a gap that is entirely behind the durable ACK watermark.
            // If any gapped frame will replay first, accepting this reset would
            // hide the unsafe wire-order gap and let the server observe missing
            // ids before it reaches the full frame.
            if (deltaStart != 0L) {
                if (fsn > ackedFsn) {
                    runningUnackedGap = true;
                }
                if (isDeferred && !isIncludingDeferredTail) {
                    updateDeferredTailState(p, limit, deltaStart, deltaCount, deltaEnd, tailBaseline);
                }
                return;
            }
            if (runningUnackedGap) {
                if (isDeferred && !isIncludingDeferredTail) {
                    updateDeferredTailState(p, limit, deltaStart, deltaCount, deltaEnd, tailBaseline);
                }
                return;
            }
            runningGap = false;
            runningCoverage = baseline;
            // Rewinding the write cursor to 0 means the NEXT appendRaw overwrites
            // [0, committedRawLen) in place -- bytes the committed snapshot still
            // counts. That is harmless when a commit-bearing frame follows (accept()
            // re-checkpoints and clears this flag), but a reset inside an uncommitted
            // deferred TAIL never gets that refresh, and finish() would then hand out
            // the old counts over the tail's bytes: silent symbol misattribution.
            hasRewoundSinceCommit = true;
            tailBaseline = baseline;
            runningRawLen = 0;
            runningRawCount = 0;
        }
        if (deltaStart > runningCoverage) {
            markGap(fsn);
            if (isDeferred && !isIncludingDeferredTail) {
                updateDeferredTailState(p, limit, deltaStart, deltaCount, deltaEnd, tailBaseline);
            }
            return;
        }
        // The segment scan already CRC-validated this frame. When its entire
        // range is covered, entry parsing cannot extend recovery state, so skip
        // the cardinality-proportional payload walk.
        if (deltaEnd <= runningCoverage) {
            if (isDeferred && !isIncludingDeferredTail) {
                updateDeferredTailState(p, limit, deltaStart, deltaCount, deltaEnd, tailBaseline);
            }
            return;
        }

        // runningCoverage is loop-invariant here -- it only advances after the walk --
        // and id ascends from deltaStart, so `id >= runningCoverage` is a step
        // predicate: the entries this frame contributes are always ONE contiguous run
        // at the tail of its delta section. Note where that run starts and copy it in a
        // single memcpy once the walk succeeds, rather than paying a bound check, a
        // capacity check and a ~12-byte copyMemory per symbol. Recovery walks the whole
        // backlog, and the workload this feature exists for introduces a new symbol per
        // ROW, so that is millions of stub-dispatched small copies where one bulk copy
        // per frame does the job.
        //
        // Deferring the copy past the markGap bail-outs also drops the partial prefix
        // the per-entry version used to leave behind. That residue was already
        // unreachable -- a gap pins coverage() at -1, and a later self-sufficient frame
        // resets runningRawLen/runningRawCount -- so not writing it is equivalent, and
        // leaves less state to reason about.
        long id = deltaStart;
        long suffixStart = 0L;
        int suffixCount = 0;
        for (long i = 0; i < deltaCount; i++, id++) {
            symbolEntriesVisited++;
            long entryStart = p;
            long encodedLen = readVarint(p, limit);
            if (encodedLen < 0L) {
                markGap(fsn);
                if (isDeferred) {
                    isTailGap = true;
                }
                return;
            }
            int varintLen = (int) (encodedLen & 7L);
            long symbolLen = encodedLen >>> 3;
            p += varintLen;
            if (symbolLen > limit - p) {
                markGap(fsn);
                if (isDeferred) {
                    isTailGap = true;
                }
                return;
            }
            p += symbolLen;
            if (id >= runningCoverage) {
                if (suffixCount == 0) {
                    suffixStart = entryStart;
                }
                suffixCount++;
            }
        }
        if (suffixCount > 0) {
            appendRaw(suffixStart, (int) (p - suffixStart), suffixCount);
        }
        if (deltaEnd > runningCoverage) {
            runningCoverage = deltaEnd;
        }
        if (isDeferred && !isIncludingDeferredTail) {
            applyValidatedTailAdvance(deltaStart, deltaEnd, tailBaseline);
        }
    }

    private void markGap(long fsn) {
        runningGap = true;
        if (fsn > ackedFsn) {
            runningUnackedGap = true;
        }
    }

    private void updateDeferredTailState(
            long p,
            long limit,
            long deltaStart,
            long deltaCount,
            long deltaEnd,
            long tailBaseline
    ) {
        boolean wouldReset = isTailGap && deltaStart == 0L;
        boolean wouldExtend = !isTailGap && deltaStart <= tailRunningCoverage && deltaEnd > tailRunningCoverage;
        if (!wouldReset && !wouldExtend) {
            if (!isTailGap && deltaStart > tailRunningCoverage) {
                isTailGap = true;
            }
            return;
        }
        if (!validateDeltaEntries(p, limit, deltaCount)) {
            isTailGap = true;
            return;
        }
        applyValidatedTailAdvance(deltaStart, deltaEnd, tailBaseline);
    }

    private boolean validateDeltaEntries(long p, long limit, long deltaCount) {
        for (long i = 0; i < deltaCount; i++) {
            symbolEntriesVisited++;
            long encodedLen = readVarint(p, limit);
            if (encodedLen < 0L) {
                return false;
            }
            int varintLen = (int) (encodedLen & 7L);
            long symbolLen = encodedLen >>> 3;
            p += varintLen;
            if (symbolLen > limit - p) {
                return false;
            }
            p += symbolLen;
        }
        return true;
    }

    /**
     * Returns {@code (value << 3) | encodedByteCount}, or {@code -1} for an
     * unterminated/oversized 32-bit protocol varint.
     */
    private static long readVarint(long p, long limit) {
        long value = 0L;
        int shift = 0;
        int bytes = 0;
        while (p < limit && bytes < 5) {
            byte b = Unsafe.getUnsafe().getByte(p++);
            value |= (long) (b & 0x7F) << shift;
            bytes++;
            if ((b & 0x80) == 0) {
                return (value << 3) | bytes;
            }
            shift += 7;
        }
        return -1L;
    }
}
