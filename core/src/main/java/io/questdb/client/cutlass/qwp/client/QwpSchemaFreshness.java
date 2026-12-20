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

/**
 * Tracks when the server last confirmed the schema snapshot a sender caches
 * for one table. The sender converts values against that snapshot, so after a
 * column type change it converts to the old type until it learns of the change.
 * <p>
 * The server reports a change in its reply to a frame that writes the table,
 * and the client applies that feedback before it advances the OK watermark.
 * Once the watermark covers such a frame, the cached snapshot was current when
 * the frame was flushed. A DESCRIBE confirms the snapshot when its reply
 * arrives, so a lookup that waited past the age limit does not leave the
 * snapshot immediately stale on the next batch.
 * <p>
 * One frame at a time waits for confirmation, the oldest uncovered one, since
 * its reply arrives first. Frames published while it waits are not recorded.
 * <p>
 * A re-check the server did not answer defers the next one by at least the age
 * limit (or the failed lookup's wait duration when longer).
 * <p>
 * A column type change can also show as rows the snapshot rejects. While the
 * table holds pending rows, its batch keeps the snapshot, and rows that fail
 * reach no {@code at()} that could flush the batch, so no reply reports the
 * change. A rejection triggers an immediate rate-limited check via
 * {@link #tryTakeRecheck}, and any rejection that could not check (offline or
 * rate-limited) marks {@link #isRecheckDue()} so the next row checks when able.
 * <p>
 * The producer thread owns this object; it is not thread-safe.
 */
public final class QwpSchemaFreshness {
    private static final long NO_FRAME = -1L;
    private long confirmedNanos;
    private long failedCheckDeferralNanos;
    private long failedCheckEpoch;
    private long failedCheckNanos;
    private long frameFsn = NO_FRAME;
    private long frameNanos;
    private boolean hasConfirmation;
    private boolean hasFailedCheck;
    private boolean hasPendingSchemaRefresh;
    private boolean hasRechecked;
    private boolean isConsulted;
    private boolean isRecheckDue;
    private String legacyFallbackReason;
    private long recheckNanos;

    public void clearConsulted() {
        isConsulted = false;
    }

    public void clearLegacyFallback() {
        legacyFallbackReason = null;
    }

    public void clearPendingSchemaRefresh() {
        hasPendingSchemaRefresh = false;
    }

    public void clearRecheckDue() {
        isRecheckDue = false;
    }

    /**
     * Records that the server confirmed the snapshot as of {@code nanos}. An
     * earlier confirmation never replaces a later one.
     */
    public void confirm(long nanos) {
        if (!hasConfirmation || nanos - confirmedNanos > 0) {
            confirmedNanos = nanos;
            hasConfirmation = true;
        }
    }

    /**
     * Records that a rejection-triggered DESCRIBE completed at {@code nanos},
     * confirming the snapshot and anchoring the rate-limit interval from
     * completion so a slow lookup does not trigger another immediately.
     */
    public void confirmRecheck(long nanos) {
        confirm(nanos);
        if (!hasRechecked || nanos - recheckNanos > 0) {
            recheckNanos = nanos;
            hasRechecked = true;
        }
    }

    /**
     * Records that a lookup ending at {@code nowNanos} on {@code connectionEpoch}
     * got no answer, deferring retries on that same connection epoch by the
     * caller's age limit. A reconnect advances the epoch and clears the deferral
     * immediately.
     */
    public void deferCheck(long nowNanos, long connectionEpoch) {
        deferCheck(nowNanos, 0L, connectionEpoch);
    }

    /**
     * Records that a lookup ending at {@code nowNanos} on {@code connectionEpoch}
     * got no answer, deferring retries on that same connection epoch by at least
     * {@code deferralNanos}. A reconnect advances the epoch and clears the
     * deferral immediately.
     */
    public void deferCheck(long nowNanos, long deferralNanos, long connectionEpoch) {
        failedCheckNanos = nowNanos;
        failedCheckDeferralNanos = Math.max(0L, deferralNanos);
        failedCheckEpoch = connectionEpoch;
        hasFailedCheck = true;
    }

    /**
     * Reports whether a failed check on {@code connectionEpoch} still defers
     * retries at {@code nowNanos}.
     */
    public boolean isCheckDeferred(long nowNanos, long maxAgeNanos, long connectionEpoch) {
        return hasFailedCheck
                && failedCheckEpoch == connectionEpoch
                && nowNanos - failedCheckNanos <= Math.max(maxAgeNanos, failedCheckDeferralNanos);
    }

    /**
     * Whether the current batch of the table consulted the cached schema, so
     * that the frame carrying it can confirm the cache.
     */
    public boolean isConsulted() {
        return isConsulted;
    }

    /**
     * Same as {@link #isExpired(long, long, long, long, long)} with
     * {@code maxAgeNanos} as the failed-check deferral floor.
     */
    public boolean isExpired(long nowNanos, long maxAgeNanos, long okFsn, long connectionEpoch) {
        return isExpired(nowNanos, maxAgeNanos, maxAgeNanos, okFsn, connectionEpoch);
    }

    /**
     * Reports whether the snapshot needs a re-check at {@code nowNanos}: no
     * confirmation lies within {@code maxAgeNanos}, and no failed check on
     * {@code connectionEpoch} still defers retries using {@code deferralFloorNanos}
     * as the minimum failed-check backoff. A waiting frame that {@code okFsn}
     * covers confirms the snapshot first.
     */
    public boolean isExpired(
            long nowNanos,
            long maxAgeNanos,
            long deferralFloorNanos,
            long okFsn,
            long connectionEpoch
    ) {
        confirmCoveredFrame(okFsn);
        return (!hasConfirmation || nowNanos - confirmedNanos > maxAgeNanos)
                && !isCheckDeferred(nowNanos, deferralFloorNanos, connectionEpoch);
    }

    public boolean hasPendingSchemaRefresh() {
        return hasPendingSchemaRefresh;
    }

    /**
     * Reports whether a prior rejection still asks for a re-check, before the
     * interval of {@link #takeRecheck} applies.
     */
    public boolean isRecheckDue() {
        return isRecheckDue;
    }

    /**
     * Marks that the current batch of the table consults the cached schema.
     */
    public void markConsulted() {
        isConsulted = true;
    }

    /**
     * Records that a confirmed schema change requires flushing any old-typed
     * pending rows and rebinding before the next row on this table starts.
     */
    public void markPendingSchemaRefresh() {
        hasPendingSchemaRefresh = true;
        isRecheckDue = false;
    }

    /**
     * Records that a frame up to {@code fsn} carried the consulted batch,
     * flushed at {@code flushNanos}, and clears the consulted mark. The frame
     * waits for confirmation unless an earlier frame still does.
     */
    public void onFramePublished(long fsn, long flushNanos, long okFsn) {
        isConsulted = false;
        confirmCoveredFrame(okFsn);
        if (frameFsn == NO_FRAME) {
            frameFsn = fsn;
            frameNanos = flushNanos;
        }
    }

    /**
     * Records a row the table accepted, which clears any pending re-check.
     */
    public void onRowAccepted() {
        isRecheckDue = false;
    }

    /**
     * Records a row the snapshot rejected for a column it knows, when the
     * failure path could not verify against the server immediately.
     */
    public void onRowRejected() {
        isRecheckDue = true;
    }

    /**
     * Records a legacy fallback reason and returns {@code true} when this table
     * transitioned into legacy fallback or its fallback reason changed.
     */
    public boolean recordLegacyFallback(String reason) {
        if (reason.equals(legacyFallbackReason)) {
            return false;
        }
        legacyFallbackReason = reason;
        return true;
    }

    /**
     * Reports whether to re-check the snapshot at {@code nowNanos} due to an
     * earlier rejection that could not verify immediately.
     */
    public boolean takeRecheck(long nowNanos, long minIntervalNanos, long connectionEpoch) {
        if (!isRecheckDue) {
            return false;
        }
        return tryTakeRecheck(nowNanos, minIntervalNanos, connectionEpoch);
    }

    /**
     * Attempts to claim a rate-limited schema re-check at {@code nowNanos}. If
     * the interval or a failed check on {@code connectionEpoch} defers it,
     * marks {@link #isRecheckDue()} so a later row re-checks once allowed.
     */
    public boolean tryTakeRecheck(long nowNanos, long minIntervalNanos, long connectionEpoch) {
        if ((hasRechecked && nowNanos - recheckNanos <= minIntervalNanos)
                || isCheckDeferred(nowNanos, minIntervalNanos, connectionEpoch)) {
            isRecheckDue = true;
            return false;
        }
        isRecheckDue = false;
        recheckNanos = nowNanos;
        hasRechecked = true;
        return true;
    }

    private void confirmCoveredFrame(long okFsn) {
        if (frameFsn != NO_FRAME && okFsn >= frameFsn) {
            confirm(frameNanos);
            frameFsn = NO_FRAME;
        }
    }
}
