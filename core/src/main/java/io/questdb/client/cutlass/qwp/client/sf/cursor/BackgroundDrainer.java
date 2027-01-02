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

package io.questdb.client.cutlass.qwp.client.sf.cursor;

import io.questdb.client.SenderError;
import io.questdb.client.SenderErrorHandler;
import io.questdb.client.cutlass.http.client.WebSocketClient;
import io.questdb.client.cutlass.http.client.WebSocketUpgradeException;
import io.questdb.client.cutlass.qwp.client.DurableAckTiers;
import io.questdb.client.cutlass.qwp.client.QwpAuthFailedException;
import io.questdb.client.cutlass.qwp.client.QwpCredentialUnavailableException;
import io.questdb.client.cutlass.qwp.client.QwpDurableAckMismatchException;
import io.questdb.client.cutlass.qwp.client.QwpIngressRoleRejectedException;
import io.questdb.client.cutlass.qwp.client.QwpManagedDiscoveryUnavailableException;
import io.questdb.client.cutlass.qwp.client.QwpManagedHandshakeRefusedException;
import io.questdb.client.cutlass.qwp.client.QwpOwnedByMismatchException;
import io.questdb.client.cutlass.qwp.client.QwpRoleMismatchException;
import io.questdb.client.cutlass.qwp.client.QwpVersionMismatchException;
import io.questdb.client.cutlass.qwp.client.managed.CoordinatorWatchStateMachine;
import io.questdb.client.cutlass.qwp.client.managed.ManagedProtocolException;
import org.jetbrains.annotations.TestOnly;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.concurrent.TimeUnit;
import java.util.concurrent.locks.LockSupport;
import java.util.function.Consumer;
import java.util.function.LongSupplier;

/**
 * Empties one orphan slot, then exits. Owned by
 * {@link BackgroundDrainerPool}; one instance per slot.
 * <p>
 * Lifecycle:
 * <ol>
 *   <li>Acquire the parent-anchored logical-slot lock and revalidate the
 *       scanner snapshot; skip silently on contention or a stale snapshot.</li>
 *   <li>Acquire the slot's {@code .lock}, then release the logical lock.</li>
 *   <li>Open a {@link CursorSendEngine} on the slot — recovery picks up
 *       every {@code .sfa} file already on disk.</li>
 *   <li>Open a fresh {@link WebSocketClient} via the supplied factory
 *       (separate connection from the foreground sender).</li>
 *   <li>Run a {@link CursorWebSocketSendLoop} until {@code ackedFsn}
 *       catches up to the snapshot of {@code publishedFsn} taken at
 *       startup. No appends — the drainer is read-only on the slot.</li>
 *   <li>Close everything in reverse order; release the lock.</li>
 * </ol>
 * <p>
 * On terminal failure (auth-rejection on reconnect, a cluster-wide capability
 * gap -- no durable ack, or an {@code owned_by} no endpoint confirms -- that
 * exhausts its settle budget, corrupt or incomplete durable recovery state), the
 * drainer drops a
 * {@link OrphanScanner#FAILED_SENTINEL_NAME} sentinel into the slot before
 * exiting. Future scans skip the slot until an operator clears the sentinel —
 * bounded automatic retry, then human-in-the-loop. Operational setup failures
 * leave no sentinel so a later orphan scan can retry. Nor does a coordinator that
 * refuses the managed discovery lookup: the refusal says nothing about the rows,
 * and ends when the certificate or the coordinator's list of allowed names is
 * corrected. JVM/programming Errors
 * also leave no sentinel and propagate after teardown. A transient all-replica
 * failover window is NOT terminal: it is retried indefinitely (Invariant B),
 * never quarantined on a wall-clock budget or attempt cap.
 */
public final class BackgroundDrainer implements Runnable {

    /**
     * Cap on consecutive capability-gap attempts at initial connect before the
     * drainer escalates to a {@code .failed} sentinel. Applies ONLY to a genuine
     * cluster-wide capability gap: a server that upgrades but does not advertise
     * durable ack ({@link QwpDurableAckMismatchException}), or does not confirm
     * the owner named in {@code owned_by} ({@link QwpOwnedByMismatchException}),
     * both counted in one episode; a
     * transient all-replica failover window (role reject) is retried
     * indefinitely and is never subject to this cap (Invariant B). The
     * wall-clock budget {@code reconnectMaxDurationMillis} also caps this
     * capability-gap loop; whichever is hit first triggers escalation. Both
     * halves of the budget measure a capability-gap <i>episode</i>: the
     * wall clock accumulates only across uninterrupted gap-to-gap intervals.
     * Any intervening transport or role state restarts the episode: capability
     * gaps separated by an unrelated transient are not consecutive evidence
     * of a persistent cluster capability mismatch. 16
     * attempts gives the cluster room to settle through a rolling upgrade
     * (each attempt walks every endpoint internally) without letting a genuine
     * cluster-wide misconfig hang the drainer forever.
     */
    public static final int DEFAULT_MAX_DURABLE_ACK_MISMATCH_ATTEMPTS = 16;
    /**
     * Attempt threshold for {@code 401}/{@code 403} rejections an orphan drainer rides out before it
     * may quarantine the slot, when - and only when - the credential is a ROTATING one
     * ({@link CursorWebSocketSendLoop.ReconnectFactory#hasDynamicCredential()}). Against a constant
     * credential a rejection stays terminal on the first sweep, as it always was.
     * <p>
     * The attempt threshold is necessary but not sufficient: the rejection must also PERSIST for at least
     * the dwell returned by {@link #dynamicCredentialAuthDwellNanos(long)} - {@code
     * reconnectMaxDurationMillis}, clamped so an unbounded configuration cannot disable the escalation -
     * measured from the first rejection of the current uninterrupted run. A transient in between (role
     * reject, transport, credential-unavailable) restarts that measurement, because time the drainer spent
     * unable to reach anyone is not time the credential spent rejected. This wall-clock floor gives IdP
     * signing-key and resource-server JWKS caches time to converge even when capped backoff can accumulate
     * six attempts in only a few seconds. A credential that stays rejected still reaches a human after both
     * thresholds are met rather than pinning the slot and a drainer-pool worker forever.
     * Note it cannot repair a PERSISTENT clock skew: the provider keeps serving the same cached token, so
     * those sweeps eventually exhaust both thresholds and quarantine, which is the right end state for a
     * condition that is not healing.
     */
    public static final int DEFAULT_MAX_DYNAMIC_CREDENTIAL_AUTH_ATTEMPTS = 6;
    /**
     * Hard ceiling on rotating-credential {@code 401}/{@code 403} rejections within one no-ack-progress
     * episode, whatever the dwell says.
     * <p>
     * The dwell is a wall clock anchored at the first rejection of the current run, and the
     * capability-gap, role-reject and transport arms all rewind that anchor - deliberately, so an
     * unrelated outage cannot satisfy the floor for free. The attempt threshold beside it is only ever
     * reset by real ack progress. That asymmetry is what the gate needs in the ordinary case and what
     * breaks it in the pathological one: a cluster that ALTERNATES - reject, blip, reject, blip - rewinds
     * the anchor before every rejection, so the elapsed dwell is always ~0, the AND can never be
     * satisfied, and the ride-out never ends. The drainer then sweeps forever with no ack progress: no
     * {@code .failed} sentinel, no {@code DATA_LOSS} report, the slot lock held, and one worker of a
     * fixed-size {@link BackgroundDrainerPool} pinned for the life of the process - the exact outcome
     * {@link #MAX_DYNAMIC_CREDENTIAL_AUTH_DWELL_MILLIS} exists to prevent, reached by a different route.
     * <p>
     * An attempt cap is the right backstop precisely because nothing rewinds it: it shares the attempt
     * counter's episode scope, so it bounds the ride-out however the rejections are spaced. It is set far
     * above {@link #DEFAULT_MAX_DYNAMIC_CREDENTIAL_AUTH_ATTEMPTS} on purpose - the dwell decides every
     * case that is not pathological, and this only ever fires when the dwell has been rendered
     * unsatisfiable.
     */
    public static final int MAX_DYNAMIC_CREDENTIAL_AUTH_ATTEMPTS_PER_EPISODE = 256;
    /**
     * Ceiling on the rotating-credential {@code 401}/{@code 403} wall-clock dwell, independent of the user
     * knob it is otherwise derived from.
     * <p>
     * The dwell is an AND with the attempt threshold - both must be exhausted before an orphan slot is
     * quarantined - and it is taken from {@code reconnect_max_duration_millis}, which is validated only as
     * {@code > 0} and whose documented way to ask a reconnect never to give up is {@code Long.MAX_VALUE}.
     * {@code TimeUnit} saturates that, so the dwell conjunct became unsatisfiable and the ride-out never
     * ended: the drainer swept forever, never wrote the {@code .failed} sentinel, never reported
     * {@code DATA_LOSS}, and pinned the slot lock plus one worker of a FIXED-size
     * {@link BackgroundDrainerPool} for the life of the process, starving every other orphan slot. The
     * capability-gap gate below survives the same saturation because it is an OR; this gate cannot be an OR
     * without losing the dwell floor that stops a healing credential being abandoned in the seconds capped
     * backoff needs to spend six attempts, so it is clamped instead.
     * <p>
     * Set to the DEFAULT reconnect budget rather than a new figure: five minutes is already what this design
     * calls a settle budget, and a larger configured value is a statement about reconnect persistence, not
     * about how long a credential failure may stay hidden from an operator. A smaller configured value is
     * honoured as-is, so tuning down still works.
     */
    public static final long MAX_DYNAMIC_CREDENTIAL_AUTH_DWELL_MILLIS =
            CursorWebSocketSendLoop.DEFAULT_RECONNECT_MAX_DURATION_MILLIS;
    private static final Logger LOG = LoggerFactory.getLogger(BackgroundDrainer.class);
    /** How often to wake and re-check ackedFsn vs target. */
    private static final long POLL_NANOS = 50_000_000L; // 50 ms
    /**
     * Upper bound on a single backoff park so {@link #requestStop()} is
     * honored promptly even without the unpark (e.g. a permit consumed by
     * an earlier spurious wakeup). Keeps the pool's post-stop grace window
     * ({@code BackgroundDrainerPool.STOP_GRACE_MILLIS}) meaningful: a
     * stopping drainer wakes at least every 50ms to re-check the flag.
     */
    private static final long STOP_CHECK_PARK_CHUNK_NANOS = 50_000_000L; // 50 ms
    private final CursorWebSocketSendLoop.ReconnectFactory clientFactory;
    private final long durableAckKeepaliveIntervalMillis;
    private final long reconnectInitialBackoffMillis;
    private final long reconnectMaxBackoffMillis;
    private final long reconnectMaxDurationMillis;
    private final int durableAckTiers;
    private final long segmentSizeBytes;
    private final long sfMaxTotalBytes;
    private final String slotPath;
    private final long syncIntervalNanos;
    /**
     * Escalation counters for the two bounded ride-outs, held per DRAIN rather than per call, plus the
     * ack watermark that scopes them.
     * <p>
     * The counters were locals of {@link #connectWithDurableAckRetry()}, which {@link #run()} re-enters
     * after every mid-drain terminal - so each recycle refilled the budget it is supposed to spend. A
     * cluster that flaps (connect accepted, drop, {@code 401}, recycle, repeat) looped forever with no ack
     * progress: the escalation never arrived, the slot lock was never released, and one of {@code
     * max_background_drainers} workers - four by default - stayed pinned, so four such slots starve every
     * other orphan slot of a drainer. No data is lost, but none is delivered either, and no operator ever
     * sees the quarantine.
     * <p>
     * "No ack progress" is the actual condition, and {@code ackProgressWatermark} is what measures it.
     * Spanning the whole drain instead over-counts in the opposite direction: a drain that connects,
     * DELIVERS, then meets a later gap accumulates both runs toward one threshold, so 16 sweeps that were
     * never consecutive quarantine a slot the cluster is still draining - abandoning replayable rows behind
     * a {@code .failed} sentinel nothing in production clears. Both terminals are documented as CONSECUTIVE
     * sweeps, so {@link #noteAckProgress(long)} ends the episode the moment the wire delivers anything: a
     * durable ack past this watermark is positive proof the cluster accepted us, which is strictly stronger
     * evidence than the role-reject and transport arms that already reset these. A flap that delivers
     * nothing never advances the watermark and still escalates on schedule.
     * <p>
     * The wall-clock helpers beside them ({@code capabilityGapElapsedNanos}, {@code lastCapabilityGapNanos})
     * deliberately stay per-call: they measure an UNINTERRUPTED run, and a successful connect plus a drain
     * is an interruption, so a fresh call should start their accounting over.
     */
    private long ackProgressWatermark = Long.MIN_VALUE;
    private int capabilityGapAttempts;
    private int dynamicCredentialAuthAttempts;
    private long firstDynamicCredentialAuthFailureNanos;
    /** Latest known {@code engine.ackedFsn()}; published for visibility. */
    private volatile long ackedFsn = -1L;
    /**
     * Engine constructed by {@link #run()}, captured for test observation
     * only (e.g. asserting the inherited periodic sync interval). May
     * reference an already-closed engine once the drain ends.
     */
    private volatile CursorSendEngine engineForTesting;
    @TestOnly
    private Consumer<CursorWebSocketSendLoop> afterAckPollHookForTesting;
    private volatile LongSupplier nanoClock = System::nanoTime;
    // Ends a connect of connectWithDurableAckRetry() that blocks; requestStop() cancels it.
    private final CursorWebSocketSendLoop.ConnectCancellation connectCancellation =
            new CursorWebSocketSendLoop.ConnectCancellation();
    // Sink for this drainer's SenderError reports. Two feeds: the dataLoss fired
    // when it permanently abandons a slot behind a .failed sentinel, and the
    // non-TERMINAL reports of the drain loop itself -- an unobtainable credential
    // above all, plus the server rejections it replays through -- which run()
    // forwards by handing the loop a SenderErrorDispatcher over this sink.
    // Volatile for the same reason as `listener`: applied by the pool at submit
    // time, read on the drainer thread. Null means both are announced only via
    // LOG -- a NOP for apps without an slf4j binding -- which is exactly the
    // silence this sink exists to break.
    private volatile SenderErrorHandler errorSink;
    private volatile String lastErrorMessage;
    /**
     * Optional observer for durable-ack-unavailable transients and the
     * eventual escalation. Assignable any time before {@link #run()} starts;
     * setting it after the drainer is already running is permitted but
     * implementations must remain non-blocking and tolerate concurrent
     * re-assignment. Reads use a single volatile load into a local.
     */
    private volatile BackgroundDrainerListener listener;
    private volatile DrainOutcome outcome = DrainOutcome.PENDING;
    /**
     * Thread currently executing {@link #run()} (or a direct
     * {@link #connectWithDurableAckRetry()} call from tests). Lets
     * {@link #requestStop()} unpark a drainer sleeping in a backoff or
     * poll park instead of waiting for the park to elapse.
     */
    private volatile Thread runnerThread;
    private volatile boolean stopRequested;
    // Poison-frame detector threshold forwarded to every drain loop this
    // drainer creates; mirrors the owner sender's max_frame_rejections config.
    private final int maxHeadFrameRejections;
    // Minimum wall-clock dwell before poison escalation, forwarded to every
    // drain loop; mirrors the owner sender's poison_min_escalation_window_millis.
    private final long poisonMinEscalationWindowMillis;
    // Minimum wall-clock dwell a symbol-dict catch-up cap gap must persist before this
    // orphan drainer's send loop latches a terminal. Foreground senders retry forever;
    // this bounded policy is permitted only so a persistent orphan slot can be
    // quarantined for operator intervention.
    private final long catchUpCapGapMinEscalationWindowMillis;

    public BackgroundDrainer(
            String slotPath,
            long segmentSizeBytes,
            long sfMaxTotalBytes,
            CursorWebSocketSendLoop.ReconnectFactory clientFactory,
            long reconnectMaxDurationMillis,
            long reconnectInitialBackoffMillis,
            long reconnectMaxBackoffMillis,
            int durableAckTiers,
            long durableAckKeepaliveIntervalMillis
    ) {
        this(slotPath, segmentSizeBytes, sfMaxTotalBytes, clientFactory,
                reconnectMaxDurationMillis, reconnectInitialBackoffMillis,
                reconnectMaxBackoffMillis, durableAckTiers,
                durableAckKeepaliveIntervalMillis,
                CursorWebSocketSendLoop.DEFAULT_MAX_HEAD_FRAME_REJECTIONS,
                CursorWebSocketSendLoop.DEFAULT_POISON_MIN_ESCALATION_WINDOW_MILLIS,
                CursorWebSocketSendLoop.DEFAULT_CATCHUP_CAP_GAP_MIN_ESCALATION_WINDOW_MILLIS);
    }

    /**
     * Master constructor — also accepts the poison-frame detector threshold
     * ({@code max_frame_rejections}) forwarded to the drain loop's
     * {@link CursorWebSocketSendLoop}: the drainer replays the owner sender's
     * SF data, so it must honor the same configured threshold.
     */
    public BackgroundDrainer(
            String slotPath,
            long segmentSizeBytes,
            long sfMaxTotalBytes,
            CursorWebSocketSendLoop.ReconnectFactory clientFactory,
            long reconnectMaxDurationMillis,
            long reconnectInitialBackoffMillis,
            long reconnectMaxBackoffMillis,
            int durableAckTiers,
            long durableAckKeepaliveIntervalMillis,
            int maxHeadFrameRejections,
            long poisonMinEscalationWindowMillis,
            long catchUpCapGapMinEscalationWindowMillis
    ) {
        this(slotPath, segmentSizeBytes, sfMaxTotalBytes, 0L, clientFactory,
                reconnectMaxDurationMillis, reconnectInitialBackoffMillis,
                reconnectMaxBackoffMillis, durableAckTiers,
                durableAckKeepaliveIntervalMillis, maxHeadFrameRejections,
                poisonMinEscalationWindowMillis,
                catchUpCapGapMinEscalationWindowMillis);
    }

    /**
     * Master constructor with the periodic SF checkpoint interval inherited
     * from the sender that adopted the orphan slot.
     */
    public BackgroundDrainer(
            String slotPath,
            long segmentSizeBytes,
            long sfMaxTotalBytes,
            long syncIntervalNanos,
            CursorWebSocketSendLoop.ReconnectFactory clientFactory,
            long reconnectMaxDurationMillis,
            long reconnectInitialBackoffMillis,
            long reconnectMaxBackoffMillis,
            int durableAckTiers,
            long durableAckKeepaliveIntervalMillis,
            int maxHeadFrameRejections,
            long poisonMinEscalationWindowMillis,
            long catchUpCapGapMinEscalationWindowMillis
    ) {
        this.slotPath = slotPath;
        this.segmentSizeBytes = segmentSizeBytes;
        this.sfMaxTotalBytes = sfMaxTotalBytes;
        this.syncIntervalNanos = syncIntervalNanos;
        this.clientFactory = clientFactory;
        this.reconnectMaxDurationMillis = reconnectMaxDurationMillis;
        this.reconnectInitialBackoffMillis = reconnectInitialBackoffMillis;
        this.reconnectMaxBackoffMillis = reconnectMaxBackoffMillis;
        this.durableAckTiers = durableAckTiers;
        this.durableAckKeepaliveIntervalMillis = durableAckKeepaliveIntervalMillis;
        this.maxHeadFrameRejections = maxHeadFrameRejections;
        this.poisonMinEscalationWindowMillis = poisonMinEscalationWindowMillis;
        this.catchUpCapGapMinEscalationWindowMillis = catchUpCapGapMinEscalationWindowMillis;
    }

    /**
     * No-op drainer used by tests that exercise listener propagation in
     * {@link BackgroundDrainerPool}. All collaborators are null/zero, so
     * {@link #run()} fails fast — the executor swallows the failure, which
     * is fine because the tests assert listener state on the drainer
     * instance directly, not on any side effect of running.
     */
    @TestOnly
    public BackgroundDrainer() {
        this(null, 0L, 0L, null, 0L, 0L, 0L, DurableAckTiers.NONE, 0L,
                CursorWebSocketSendLoop.DEFAULT_MAX_HEAD_FRAME_REJECTIONS, 0L, 0L);
    }

    /**
     * The effective wall-clock dwell the rotating-credential {@code 401} ride-out uses: the configured
     * reconnect budget, clamped to {@link #MAX_DYNAMIC_CREDENTIAL_AUTH_DWELL_MILLIS} so that an
     * "effectively unbounded" configuration cannot disable the escalation entirely.
     * <p>
     * Public and pure so the clamp can be asserted directly. The alternative - proving it end to end - means
     * waiting out the ceiling, which is five minutes of wall clock in a test.
     *
     * @param reconnectMaxDurationMillis the configured {@code reconnect_max_duration_millis}
     * @return the dwell in nanoseconds, always finite
     */
    public static long dynamicCredentialAuthDwellNanos(long reconnectMaxDurationMillis) {
        return Math.min(
                TimeUnit.MILLISECONDS.toNanos(reconnectMaxDurationMillis),
                TimeUnit.MILLISECONDS.toNanos(MAX_DYNAMIC_CREDENTIAL_AUTH_DWELL_MILLIS));
    }

    /**
     * Budgeted connect with retry on whole-cluster durable-ack unavailability:
     * the initial connect, and re-entered from {@link #run()} whenever a
     * mid-drain reconnect sweep hits the same capability gap (each re-entry
     * is a fresh episode -- a successful connect ended the previous one).
     * The wrapped {@code clientFactory.reconnect(cancellation)} already walks
     * every configured endpoint per attempt and only throws
     * {@link QwpDurableAckMismatchException} when none of them advertise
     * durable ack -- i.e. the symptom of a misconfigured cluster or a
     * rolling-upgrade transient. A writable endpoint that answers 101 without
     * confirming the requested {@code owned_by}
     * ({@link QwpOwnedByMismatchException}) is the same kind of gap and shares
     * the budget below.
     * <p>
     * Blocking foreground startup keeps its fail-fast policy, while asynchronous
     * foreground startup and reconnect keep buffering and retrying through a
     * rolling capability change. The orphan drainer is asymmetric: source data is
     * pinned (durable-ack-mode trims only on STATUS_DURABLE_ACK frames,
     * which the offending endpoints by definition do not send), so we
     * give the cluster a budget to settle before quarantining the slot.
     * On each failed sweep the listener is notified and the loop backs
     * off; once consecutive attempts or wall time exceed the configured
     * budget, the drainer drops a {@code .failed} sentinel and exits
     * exactly as the original single-shot path did.
     * <p>
     * The budget measures a capability-gap <i>episode</i>: consecutive
     * {@link QwpDurableAckMismatchException} or {@link QwpOwnedByMismatchException}
     * sweeps only. Transient
     * conditions -- an all-replica failover window (role reject) or a
     * transport error -- are retried indefinitely (Invariant B) and never
     * consume the budget. Either transient restarts the attempt count and wall
     * clock so only uninterrupted capability-gap sweeps can escalate.
     * Genuine terminals (a constant-credential auth failure, a rotating-credential
     * auth failure that exhausts both its attempt threshold and wall-clock floor,
     * or a non-421 upgrade reject) mark the slot failed and exit.
     *
     * @return a fresh durable-ack-capable client, or {@code null} if
     *         {@link #outcome} has been set to FAILED or STOPPED
     */
    public WebSocketClient connectWithDurableAckRetry() {
        // run() already set runnerThread; setting it again here is a no-op
        // on that path but wires up direct callers so requestStop()
        // can unpark them too.
        runnerThread = Thread.currentThread();
        final LongSupplier clock = this.nanoClock;
        long backoffMillis = reconnectInitialBackoffMillis;
        // Capability-gap settle budget. Counts ONLY consecutive
        // QwpDurableAckMismatchException sweeps; the wall-clock half
        // accumulates ONLY across uninterrupted gap-to-gap intervals, so
        // transient churn (role reject, transport) can never burn the budget
        // -- neither before the first gap is observed nor mid-episode. Any
        // intervening role or transport state resets the episode: after the
        // cluster leaves the capability-gap state, later gaps must establish a
        // fresh consecutive run before quarantine is permitted.
        // (capabilityGapAttempts is a field - see its declaration)
        // 401/403 sweeps ridden out so far, counted only for a ROTATING credential (see
        // DEFAULT_MAX_DYNAMIC_CREDENTIAL_AUTH_ATTEMPTS). Not reset by the transient arms below, so a
        // credential alternating rejected/unreachable inside ONE connect attempt cannot refill it and
        // stall the quarantine an operator needs to see - unlike the capability-gap episode, and unlike
        // the dwell anchor beside it, which does restart because it measures persistence rather than
        // count.
        //
        // It is a FIELD, so a mid-drain recycle cannot refill it - see its declaration.
        // (dynamicCredentialAuthAttempts is a field)
        // The rotating-auth wall-clock floor is anchored at the first 401/403 of the CURRENT run of
        // rejections: a transient class in between (role reject, transport, credential-unavailable) restarts
        // it, because the dwell measures how long the rejection persisted, not how long the drainer has been
        // running. A recycle is NOT such an interruption for this anchor: it is a field, so the dwell spans
        // recycles, which is what lets a flapping credential reach the escalation at all - the attempt
        // threshold alone cannot, because the gate is an AND. The attempt threshold, unlike this, never
        // resets during the drain. A zero value means no rejection has been observed.
        // (firstDynamicCredentialAuthFailureNanos is a field)
        // Wall-clock time accumulated across uninterrupted gap-to-gap
        // intervals of the current episode; escalates once it reaches
        // reconnectBudgetNanos (or the attempt cap fires first).
        long capabilityGapElapsedNanos = 0L;
        // Timestamp of the previous capability-gap sweep; 0 = the next gap
        // charges nothing because a fresh episode is starting.
        long lastCapabilityGapNanos = 0L;
        // Saturate rather than multiply: reconnect_max_duration_millis is validated only
        // as > 0, so a large value (Long.MAX_VALUE is the natural way to ask for "never
        // give up") wraps a raw multiply NEGATIVE. capabilityGapElapsedNanos then clears
        // the budget on the FIRST capability-gap sweep -- 0 >= a negative -- and, because
        // this gate is an OR with the attempt cap, nothing else holds it back: the slot
        // quarantines immediately, skipping the whole 16-sweep settle budget. Asking for
        // more tolerance would buy exactly none. TimeUnit clamps at Long.MAX_VALUE, which
        // is the intended "effectively unbounded". CursorWebSocketSendLoop's dwell
        // conversion guards the same way for the same reason.
        final long reconnectBudgetNanos =
                TimeUnit.MILLISECONDS.toNanos(reconnectMaxDurationMillis);
        // The rotating-401 gate needs its own, clamped copy: it is an AND, so an unbounded value there is
        // not "effectively unbounded" but "never escalates". The capability-gap gate below keeps the raw
        // budget - it is an OR, so its attempt cap fires regardless.
        final long dynamicCredentialAuthDwellNanos =
                dynamicCredentialAuthDwellNanos(reconnectMaxDurationMillis);
        // Observability-only counter for the transient all-replica window;
        // never consulted for escalation (Invariant B).
        int roleRejectAttempts = 0;
        // Throttle the all-replica retry WARN to one per 5s: a real failover
        // window can last minutes and (Invariant B) is retried indefinitely, so
        // per-attempt logging would flood. Mirrors CursorWebSocketSendLoop.
        long lastReplicaWarnNanos = 0L;
        long lastTransportWarnNanos = 0L;
        boolean hasPlannedUpgradeLogged = false;
        long lastPlannedUpgradeLogNanos = 0L;
        boolean plannedUpgradeWindowActive = false;
        long plannedUpgradeWindowStartNanos = 0L;
        while (!stopRequested) {
            // True only for a genuine CAPABILITY gap, which is
            // bounded by the settle budget / attempt cap. A transient all-replica
            // failover window (role reject) is retried indefinitely under
            // Invariant B and leaves this false, so its backoff is never clamped
            // to the deadline (which would otherwise busy-loop once past it).
            boolean boundedByBudget = false;
            boolean attemptPlannedUpgrade = false;
            try {
                try {
                    return clientFactory.reconnect(connectCancellation);
                } catch (Exception e) {
                    if (stopRequested) {
                        // The stop breaks the connect, so this failure proves nothing against the slot.
                        break;
                    }
                    throw e;
                }
            } catch (QwpDurableAckMismatchException | QwpOwnedByMismatchException e) {
                // Genuine cluster-wide CAPABILITY gap: a server upgraded but does
                // not advertise durable ack, or it completed the upgrade without
                // confirming the owner named in owned_by, as a server without
                // that feature does. Unlike a role reject this will not clear by
                // waiting for a promotion, so it stays terminal for the drainer --
                // give the cluster a bounded settle budget (rolling upgrade, or a
                // failover back to an upgraded node), then quarantine the slot.
                // Both gaps count toward one episode: each is a sweep that found
                // the cluster still short of a capability this slot's replay needs.
                // Caught ahead of the auth/upgrade arm, which would otherwise take
                // QwpOwnedByMismatchException, a WebSocketUpgradeException, for a
                // rejected upgrade and quarantine the slot on its first sweep.
                final boolean isDurableAckGap = e instanceof QwpDurableAckMismatchException;
                capabilityGapAttempts++;
                // Symmetry with the arm below, which restarts the capability-gap episode because an auth
                // rejection says nothing about a node's capabilities: a capability gap says nothing about the
                // credential either. We reached a node and it answered - it simply lacks the capability -
                // so this is not time the credential spent REJECTED, and charging it to the rotating-401
                // dwell would let a rolling upgrade satisfy that floor for free. The settle budget below can
                // legitimately run for the whole reconnect budget, which is exactly the span the dwell is
                // meant to require of an uninterrupted rejection.
                firstDynamicCredentialAuthFailureNanos = 0L;
                long now = System.nanoTime();
                if (lastCapabilityGapNanos != 0L) {
                    // Charge only the interval since the PREVIOUS gap sweep,
                    // and only when no transient error interrupted it. Time
                    // spent in a transient window -- before the first gap or
                    // between two gaps -- is never charged to the episode.
                    capabilityGapElapsedNanos += now - lastCapabilityGapNanos;
                }
                lastCapabilityGapNanos = now;
                long elapsedMs = capabilityGapElapsedNanos / 1_000_000L;
                boolean exhausted = capabilityGapAttempts >= DEFAULT_MAX_DURABLE_ACK_MISMATCH_ATTEMPTS
                        || capabilityGapElapsedNanos >= reconnectBudgetNanos;
                BackgroundDrainerListener l = listener;
                if (exhausted) {
                    LOG.error("drainer giving up on slot {} after {} capability-gap attempts ({}ms): {}",
                            slotPath, capabilityGapAttempts, elapsedMs, e.getMessage());
                    // The listener reports durable ack only, see BackgroundDrainerListener.
                    if (isDurableAckGap && l != null) {
                        try {
                            l.onDurableAckPersistentFailure(slotPath, capabilityGapAttempts, elapsedMs);
                        } catch (Throwable cb) {
                            LOG.warn("drainer listener onDurableAckPersistentFailure threw: {}",
                                    cb.getMessage());
                        }
                    }
                    lastErrorMessage = e.getMessage();
                    String reason = (isDurableAckGap
                            ? "durable-ack persistently unavailable after "
                            : "owned_by persistently unconfirmed after ")
                            + capabilityGapAttempts + " attempts: " + e.getMessage();
                    OrphanScanner.markFailed(slotPath, reason);
                    dispatchDataLoss(reason);
                    outcome = DrainOutcome.FAILED;
                    return null;
                }
                boundedByBudget = true;
                if (isDurableAckGap && l != null) {
                    try {
                        l.onDurableAckUnavailable(slotPath, capabilityGapAttempts);
                    } catch (Throwable cb) {
                        LOG.warn("drainer listener onDurableAckUnavailable threw: {}",
                                cb.getMessage());
                    }
                }
                LOG.warn("drainer slot {} attempt {}: {}, retrying after backoff",
                        slotPath, capabilityGapAttempts,
                        isDurableAckGap ? "durable-ack unavailable" : "owned_by not confirmed");
            } catch (QwpAuthFailedException | WebSocketUpgradeException e) {
                // A non-421 upgrade reject, and a 401/403 against a CONSTANT credential, are genuinely
                // non-retriable across the cluster: waiting will not fix them, so quarantine immediately
                // under the orphan reconnect policy.
                //
                // A 401/403 against a ROTATING credential is a different condition. The header is
                // re-derived from the caller's token provider on every sweep, so the rejection can be a
                // window that heals itself, and the next sweep carries a freshly pulled token. Quarantining
                // on the first one would permanently abandon replayable data - nothing in production clears
                // the .failed sentinel - on a fault that repairs itself. Require BOTH enough rejection
                // attempts and a minimum wall-clock dwell before quarantine: capped backoff can otherwise spend
                // the attempt threshold in seconds, far sooner than IdP signing-key/JWKS caches commonly
                // converge.
                boolean retryDynamicCredentialAuth = false;
                long dynamicCredentialAuthElapsedNanos = 0L;
                if (e instanceof QwpAuthFailedException && clientFactory.hasDynamicCredential()) {
                    dynamicCredentialAuthAttempts++;
                    long now = System.nanoTime();
                    if (firstDynamicCredentialAuthFailureNanos == 0L) {
                        firstDynamicCredentialAuthFailureNanos = now;
                    }
                    dynamicCredentialAuthElapsedNanos = now - firstDynamicCredentialAuthFailureNanos;
                    // Both thresholds still gate the quarantine - a healing credential is never abandoned
                    // early - but the dwell is the CLAMPED one, so a saturated reconnect_max_duration_millis
                    // cannot make the second conjunct unsatisfiable and turn "ride it out" into "never
                    // escalate". See MAX_DYNAMIC_CREDENTIAL_AUTH_DWELL_MILLIS.
                    // The AND of the two thresholds, under a cap that nothing can rewind. The transient
                    // arms below deliberately restart the dwell anchor, so an ALTERNATING cluster -
                    // reject, blip, reject, blip - re-anchors before every rejection and leaves the
                    // elapsed dwell permanently at ~0, making the AND unsatisfiable and the ride-out
                    // endless. The attempt counter shares this episode's scope (only ack progress clears
                    // it), so capping on it bounds the ride-out however the rejections are spaced while
                    // leaving the dwell to decide every non-pathological case. See
                    // MAX_DYNAMIC_CREDENTIAL_AUTH_ATTEMPTS_PER_EPISODE.
                    retryDynamicCredentialAuth =
                            (dynamicCredentialAuthAttempts < DEFAULT_MAX_DYNAMIC_CREDENTIAL_AUTH_ATTEMPTS
                                    || dynamicCredentialAuthElapsedNanos < dynamicCredentialAuthDwellNanos)
                                    && dynamicCredentialAuthAttempts < MAX_DYNAMIC_CREDENTIAL_AUTH_ATTEMPTS_PER_EPISODE;
                }
                if (retryDynamicCredentialAuth) {
                    lastErrorMessage = e.getMessage();
                    // An auth rejection is unrelated to any open durable-ack episode: we reached a node and
                    // it refused the credential, which says nothing about its batch cap. Restart the episode
                    // so a later gap gets its full settle budget, exactly as the transport arm below does.
                    capabilityGapAttempts = 0;
                    capabilityGapElapsedNanos = 0L;
                    lastCapabilityGapNanos = 0L;
                    // the CLAMPED dwell, which is the one the gate above just applied. Reporting the raw
                    // reconnect_max_duration_millis here was misleading exactly where the clamp matters: a
                    // saturated budget rendered as "dwell 12ms/9223372036854775807ms", telling an operator the
                    // ride-out would never end when it was in fact bounded at the ceiling.
                    LOG.warn("drainer slot {} attempt {} (threshold {}, dwell {}ms/{}ms): "
                                    + "the rotating credential was rejected ({}); retrying with a freshly pulled "
                                    + "token after backoff",
                            slotPath, dynamicCredentialAuthAttempts,
                            DEFAULT_MAX_DYNAMIC_CREDENTIAL_AUTH_ATTEMPTS,
                            dynamicCredentialAuthElapsedNanos / 1_000_000L,
                            dynamicCredentialAuthDwellNanos / 1_000_000L, e.getMessage());
                    // fall through to the shared capped-backoff block
                } else {
                    String msg = e.getMessage();
                    LOG.error("drainer terminal upgrade/auth error for slot {}: {}", slotPath, msg);
                    lastErrorMessage = msg;
                    String reason = "auth/upgrade: " + msg;
                    OrphanScanner.markFailed(slotPath, reason);
                    dispatchDataLoss(reason);
                    outcome = DrainOutcome.FAILED;
                    return null;
                }
            } catch (QwpManagedHandshakeRefusedException e) {
                if (!e.isRetriable()) {
                    String msg = e.getMessage();
                    LOG.error("drainer terminal managed handshake refusal for slot {} [status={}, code={}]: {}",
                            slotPath, e.getStatusCode(), e.getErrorCode(), msg);
                    lastErrorMessage = msg;
                    String reason = "managed-handshake-refused: " + msg;
                    OrphanScanner.markFailed(slotPath, reason);
                    dispatchDataLoss(reason);
                    outcome = DrainOutcome.FAILED;
                    return null;
                }
                lastErrorMessage = e.getMessage();
                capabilityGapAttempts = 0;
                capabilityGapElapsedNanos = 0L;
                lastCapabilityGapNanos = 0L;
                firstDynamicCredentialAuthFailureNanos = 0L;
                long nowWarn = System.nanoTime();
                if (nowWarn - lastReplicaWarnNanos >= 5_000_000_000L) {
                    LOG.warn("drainer slot {}: managed handshake refused [status={}, code={}]; retrying with fresh discovery: {}",
                            slotPath, e.getStatusCode(), e.getErrorCode(), e.getMessage());
                    lastReplicaWarnNanos = nowWarn;
                }
            } catch (QwpManagedDiscoveryUnavailableException e) {
                if (e.isRefused()) {
                    stopOnDiscoveryRefusal(e);
                    return null;
                }
                lastErrorMessage = e.getMessage();
                capabilityGapAttempts = 0;
                capabilityGapElapsedNanos = 0L;
                lastCapabilityGapNanos = 0L;
                firstDynamicCredentialAuthFailureNanos = 0L;
                long nowLog = clock.getAsLong();
                if (e.isPlannedUpgrade()) {
                    attemptPlannedUpgrade = true;
                    if (!plannedUpgradeWindowActive) {
                        plannedUpgradeWindowActive = true;
                        plannedUpgradeWindowStartNanos = nowLog;
                    }
                    if (!hasPlannedUpgradeLogged || nowLog - lastPlannedUpgradeLogNanos >= 5_000_000_000L) {
                        LOG.info("drainer slot {}: planned primary upgrade in progress [reason={}, code={}]; retrying after backoff",
                                slotPath, e.getReason(), e.getCode());
                        lastPlannedUpgradeLogNanos = nowLog;
                        hasPlannedUpgradeLogged = true;
                    }
                } else if (nowLog - lastTransportWarnNanos >= 5_000_000_000L) {
                    LOG.warn("drainer slot {}: managed discovery unavailable [reason={}, code={}]; retrying after backoff: {}",
                            slotPath, e.getReason(), e.getCode(), e.getMessage());
                    lastTransportWarnNanos = nowLog;
                }
            } catch (ManagedProtocolException e) {
                String msg = e.getMessage();
                LOG.error("drainer terminal managed protocol violation for slot {} [kind={}]: {}",
                        slotPath, e.getKind(), msg);
                lastErrorMessage = msg;
                String reason = "managed-protocol-violation: " + msg;
                OrphanScanner.markFailed(slotPath, reason);
                dispatchDataLoss(reason);
                outcome = DrainOutcome.FAILED;
                return null;
            } catch (QwpRoleMismatchException | QwpIngressRoleRejectedException e) {
                // INVARIANT B: every reachable endpoint is a REPLICA right now.
                // A replica is promotable and a primary will reappear, so this is
                // a TRANSIENT failover window, NOT a capability gap. The drainer
                // must keep retrying (capped backoff) until a primary is reachable,
                // stopRequested, or SF exhaustion -- it must NEVER quarantine the
                // slot on a wall-clock budget or an attempt cap. Surface the
                // per-attempt observability callback, then back off and retry.
                roleRejectAttempts++;
                // Topology is mid-churn: whatever node produced any earlier
                // capability-gap errors is no longer the primary the next
                // sweep hits, so the gap episode (attempts + wall clock)
                // restarts and the next gap gets the full settle budget.
                capabilityGapAttempts = 0;
                capabilityGapElapsedNanos = 0L;
                lastCapabilityGapNanos = 0L;
                // The rotating-401 dwell measures how long the REJECTION has persisted, so time spent in
                // an unrelated state is not part of it. Restart its anchor for the same reason the
                // capability-gap episode restarts above: without this, a 401, then an outage outlasting the
                // dwell, then a sixth rejection satisfies both thresholds at once and quarantines a slot on
                // a credential that was only rejected for seconds - abandoning replayable rows behind a
                // .failed sentinel nothing in production clears. The attempt counter deliberately does NOT
                // reset (a credential alternating rejected/unreachable must not refill it indefinitely), and
                // the clamped dwell (MAX_DYNAMIC_CREDENTIAL_AUTH_DWELL_MILLIS) keeps the escalation reachable
                // regardless of what reconnect_max_duration_millis is set to.
                firstDynamicCredentialAuthFailureNanos = 0L;
                BackgroundDrainerListener l = listener;
                if (l != null) {
                    try {
                        l.onPrimaryUnavailable(slotPath, roleRejectAttempts);
                    } catch (Throwable cb) {
                        LOG.warn("drainer listener onPrimaryUnavailable threw: {}",
                                cb.getMessage());
                    }
                }
                long nowWarn = System.nanoTime();
                if (nowWarn - lastReplicaWarnNanos >= 5_000_000_000L) {
                    LOG.warn("drainer slot {} attempt {}: all endpoints are replicas "
                            + "(transient failover window), retrying after backoff",
                            slotPath, roleRejectAttempts);
                    lastReplicaWarnNanos = nowWarn;
                }
            } catch (Throwable t) {
                if (t instanceof Error) {
                    // java.lang.Error (OOM, LinkageError, StackOverflowError)
                    // is a JVM/programming failure, not a transport outage:
                    // retrying cannot clear it, and spinning here would pin
                    // the slot .lock forever with no .failed sentinel and only
                    // a throttled, possibly-null-message WARN as a trace.
                    // Rethrow: run() records the failure without attempting
                    // allocation-heavy logging or a .failed write, its finally
                    // releases the lock, and then the Error remains visible.
                    throw (Error) t;
                }
                // INVARIANT B: a transport failure -- the whole cluster is
                // unreachable right now (server down, network partition) -- is
                // TRANSIENT, exactly as the live sender's background loop treats
                // it. The server will come back; keep retrying (capped backoff)
                // until it does, stopRequested, or SF exhaustion. NEVER quarantine
                // the slot on a transport error. Genuine terminals (auth /
                // non-421 upgrade / durable-ack capability gap) are handled by the
                // catches above and still fail fast. A QWP version mismatch also
                // reaches here (it extends HttpClientException, not
                // WebSocketUpgradeException) and is intentionally retried under
                // Invariant B -- but it is NOT a transport outage, so log it
                // truthfully below rather than mislabelling it "cluster unreachable".
                // The same holds for a credential the client cannot ACQUIRE
                // (QwpCredentialUnavailableException extends LineSenderException, so it
                // matches none of the typed arms above): retried indefinitely here, for
                // the reason CursorWebSocketSendLoop's matching arm spells out, but
                // named for what it is.
                lastErrorMessage = t.getMessage();
                // This unrelated state breaks the consecutive capability-gap
                // run. Restart both halves of the settle budget so a later gap
                // must establish a fresh episode before quarantine.
                capabilityGapAttempts = 0;
                capabilityGapElapsedNanos = 0L;
                lastCapabilityGapNanos = 0L;
                // The rotating-401 dwell measures how long the REJECTION has persisted, so time spent in
                // an unrelated state is not part of it. Restart its anchor for the same reason the
                // capability-gap episode restarts above: without this, a 401, then an outage outlasting the
                // dwell, then a sixth rejection satisfies both thresholds at once and quarantines a slot on
                // a credential that was only rejected for seconds - abandoning replayable rows behind a
                // .failed sentinel nothing in production clears. The attempt counter deliberately does NOT
                // reset (a credential alternating rejected/unreachable must not refill it indefinitely), and
                // the clamped dwell (MAX_DYNAMIC_CREDENTIAL_AUTH_DWELL_MILLIS) keeps the escalation reachable
                // regardless of what reconnect_max_duration_millis is set to.
                firstDynamicCredentialAuthFailureNanos = 0L;
                long nowWarn = System.nanoTime();
                if (nowWarn - lastTransportWarnNanos >= 5_000_000_000L) {
                    if (t instanceof QwpVersionMismatchException) {
                        // The cluster IS reachable: every endpoint completed the
                        // WebSocket upgrade but advertised a QWP protocol version
                        // this client cannot speak. A rolling upgrade clears this
                        // once peers converge, so Invariant B keeps retrying -- but
                        // if it persists the client binary is version-incompatible
                        // with the whole cluster and an operator must intervene
                        // (upgrade the client or the servers). Name the real
                        // condition so it is diagnosable, not hidden behind a
                        // network-outage message.
                        LOG.warn("drainer slot {}: every reachable endpoint advertises an unsupported "
                                        + "QWP protocol version ({}); retrying (rolling-upgrade window) -- "
                                        + "if this persists the client is version-incompatible with the cluster",
                                slotPath, t.getMessage());
                    } else if (t instanceof QwpCredentialUnavailableException) {
                        // Nothing was attempted on the wire: the configured token provider
                        // threw instead of handing over a credential (a failed silent
                        // refresh, a revoked or expired refresh token, an unreachable IdP,
                        // or an interactive sign-in not finished yet). The cluster may be
                        // perfectly healthy, so "cluster unreachable" sends the operator
                        // after a network fault that does not exist while the slot's rows
                        // sit undrained. Point at the credential instead.
                        LOG.warn("drainer slot {}: the token provider failed to supply a credential ({}); "
                                        + "retrying after backoff -- the slot stays un-drained until a token "
                                        + "is available",
                                slotPath, t.getMessage());
                    } else {
                        LOG.warn("drainer slot {}: cluster unreachable ({}), retrying after backoff",
                                slotPath, t.getMessage());
                    }
                    lastTransportWarnNanos = nowWarn;
                }
            }
            // Backoff before the next sweep. Honor stopRequested by parking in
            // small chunks rather than a single long park so close() doesn't
            // wait for a full sleep to elapse. Only the bounded (capability-gap)
            // path clamps to the remaining budget (the post-gap sleep is charged
            // to the episode by the next gap sweep) so it escalates promptly once
            // the accumulated gap-time runs out; the transient failover path
            // retries indefinitely and just backs off (capped exponential),
            // never busy-looping past an exhausted budget.
            boolean usePlannedCadence = attemptPlannedUpgrade
                    && reconnectInitialBackoffMillis > 0L
                    && plannedUpgradeWindowActive
                    && (clock.getAsLong() - plannedUpgradeWindowStartNanos)
                            < CoordinatorWatchStateMachine.PLANNED_UPGRADE_RECONNECT_WINDOW_NANOS;
            long sleepMillis = usePlannedCadence
                    ? CoordinatorWatchStateMachine.plannedUpgradeReconnectDelayMillis()
                    : CursorWebSocketSendLoop.backoffWithJitterMillis(backoffMillis);
            if (boundedByBudget) {
                long remainingBudgetNanos = capabilityGapElapsedNanos >= reconnectBudgetNanos
                        ? 0L
                        : reconnectBudgetNanos - capabilityGapElapsedNanos;
                sleepMillis = Math.min(sleepMillis, remainingBudgetNanos / 1_000_000L);
            }
            if (sleepMillis > 0L && !stopRequested) {
                long sleepNanos = TimeUnit.MILLISECONDS.toNanos(sleepMillis);
                long parkStartNanos = System.nanoTime();
                long parkRemainingNanos;
                while (!stopRequestedOrInterrupted()
                        && (parkRemainingNanos = sleepNanos - Math.max(0L, System.nanoTime() - parkStartNanos)) > 0L) {
                    LockSupport.parkNanos(Math.min(parkRemainingNanos, STOP_CHECK_PARK_CHUNK_NANOS));
                }
            }
            backoffMillis = usePlannedCadence
                    ? reconnectInitialBackoffMillis
                    : CursorWebSocketSendLoop.nextBackoffMillis(backoffMillis, reconnectMaxBackoffMillis);
        }
        outcome = DrainOutcome.STOPPED;
        return null;
    }

    @TestOnly
    public void setNanoClockForTest(LongSupplier nanoClock) {
        this.nanoClock = nanoClock != null ? nanoClock : System::nanoTime;
    }

    public long getAckedFsn() {
        return ackedFsn;
    }

    public String getLastErrorMessage() {
        return lastErrorMessage;
    }

    /** Currently installed listener, or {@code null}. */
    public BackgroundDrainerListener getListener() {
        return listener;
    }

    public DrainOutcome outcome() {
        return outcome;
    }

    public void requestStop() {
        stopRequested = true;
        try {
            connectCancellation.cancel();
        } catch (RuntimeException e) {
            // The transport cannot shut down its traffic: the connect runs into its timeout.
            LOG.debug("drainer slot {}: could not break the connect in flight: {}", slotPath, e.getMessage());
        }
        // Wake the drainer out of any backoff/poll park immediately so the
        // pool's bounded stop-grace window is spent unwinding (release slot
        // lock, close engine), not sleeping out the remainder of a capped
        // exponential backoff.
        Thread t = runnerThread;
        if (t != null) {
            LockSupport.unpark(t);
        }
    }

    /** True once {@link #requestStop()} has been called. */
    public boolean isStopRequested() {
        return stopRequested;
    }

    /**
     * Pre-ages the rotating-credential rejection anchor so a test can reach the
     * {@link #MAX_DYNAMIC_CREDENTIAL_AUTH_DWELL_MILLIS} ceiling without waiting it out in real time.
     * <p>
     * The clamp on the connect loop's dwell is otherwise unobservable end to end. Every other drainer test
     * configures a dwell far below the ceiling, where {@code Math.min} returns its first argument either
     * way, so the loop reverting to the raw budget leaves them all green - while a saturated
     * {@code reconnect_max_duration_millis} makes the gate's second conjunct unsatisfiable and an orphan
     * drainer sweeps forever, pinning the slot lock and one pool worker. Proving it honestly instead means
     * waiting out the ceiling, which is five minutes of wall clock per run.
     *
     * @param ageNanos how long ago the current run of rejections should appear to have begun
     */
    @TestOnly
    public void ageDynamicCredentialAuthAnchorForTesting(long ageNanos) {
        long anchor = System.nanoTime() - ageNanos;
        // 0 is the "no rejection observed yet" sentinel, and the connect loop overwrites it on the next
        // rejection - which would silently undo the ageing and make the test pass for the wrong reason.
        firstDynamicCredentialAuthFailureNanos = anchor != 0L ? anchor : 1L;
    }

    /**
     * Engine this drainer constructed, or {@code null} until {@link #run()}
     * gets past engine construction. The reference outlives the drain, so
     * tests can read construction-time state (it may be closed by then).
     */
    @TestOnly
    public CursorSendEngine getEngineForTesting() {
        return engineForTesting;
    }

    /**
     * Installs a test-only hook after the drain loop reads {@code ackedFsn} but before it checks the loop's
     * terminal latch. This makes the late-ack ordering deterministic without changing either production
     * thread's publication order.
     */
    @TestOnly
    public void setAfterAckPollHookForTesting(Consumer<CursorWebSocketSendLoop> hook) {
        afterAckPollHookForTesting = hook;
    }

    /**
     * Periodic SF checkpoint interval this drainer inherited from the
     * adopting sender at construction time.
     */
    @TestOnly
    public long getSyncIntervalNanosForTesting() {
        return syncIntervalNanos;
    }

    /**
     * Stop check for the runner thread's park loops that also folds a
     * pending thread interrupt into the stop protocol. The pool delivers
     * cancellation as an interrupt ({@code shutdownNow}) and pairs it with a
     * {@link #requestStop()} sweep — but that pairing is caller discipline.
     * An interrupt arriving WITHOUT the flag would otherwise be pathological:
     * every wait here is a {@code LockSupport.parkNanos}, which returns
     * immediately while the status is pending and never clears it, so the
     * backoff/poll loops would degrade into a 100% CPU busy-spin (for as
     * long as an outage lasts) with the slot lock pinned. Mapping the
     * interrupt onto {@code stopRequested} routes them through the normal
     * STOPPED exit instead.
     * <p>
     * The status is deliberately left set ({@code isInterrupted()}, not
     * {@code Thread.interrupted()}): the teardown in {@link #run}'s finally
     * relies on it — {@code loop.close()}'s latch await must throw rather
     * than block under a wedged I/O thread, routing engine teardown through
     * the delegation protocol (pinned by
     * {@code BackgroundDrainerInterruptedTeardownTest}).
     * <p>
     * Called on the runner thread only. The unsynchronized check-then-set is
     * safe against a concurrent {@link #requestStop()}: both writers only
     * ever transition {@code stopRequested} false→true.
     */
    private boolean stopRequestedOrInterrupted() {
        if (!stopRequested && Thread.currentThread().isInterrupted()) {
            stopRequested = true;
        }
        return stopRequested;
    }

    // Every markFailed site pairs with one of these: the .failed sentinel is
    // permanent (nothing in production clears it), so each one is a
    // permanent-abandonment verdict on the slot's unacked data. A throwing
    // sink must not disturb the drainer's own teardown arc.
    private void dispatchDataLoss(String reason) {
        if (slotPath == null) {
            // Only the @TestOnly zero-segment drainer carries a null slot path; a
            // DATA_LOSS without a quarantined path would violate the factory's contract.
            return;
        }
        reportToErrorSink(SenderError.dataLoss(reason, slotPath));
    }

    private void reportToErrorSink(SenderError error) {
        SenderErrorHandler sink = errorSink;
        if (sink != null) {
            try {
                sink.onError(error);
            } catch (Throwable t) {
                LOG.warn("drainer error sink threw while reporting slot {}: {}",
                        slotPath, String.valueOf(t));
            }
        }
    }

    /**
     * Ends the drain without the {@code .failed} sentinel, so that the next orphan scan picks the slot up again.
     */
    private void stopOnDiscoveryRefusal(QwpManagedDiscoveryUnavailableException e) {
        String msg = e.getMessage();
        LOG.error("coordinator refused the drainer of slot {}, the next sender that drains orphans tries again [code={}]: {}",
                slotPath, e.getCode(), msg);
        lastErrorMessage = msg;
        reportToErrorSink(new SenderError(
                CursorWebSocketSendLoop.discoveryRefusalCategory(e),
                SenderError.Policy.RETRIABLE,
                SenderError.NO_STATUS_BYTE,
                "managed-discovery-refused: " + msg + "; the unsent rows stay in " + slotPath
                        + " and the next sender that drains orphans tries again",
                SenderError.NO_MESSAGE_SEQUENCE,
                SenderError.NO_MESSAGE_SEQUENCE,
                SenderError.NO_MESSAGE_SEQUENCE,
                null,
                System.nanoTime()
        ));
        outcome = DrainOutcome.FAILED;
    }

    /**
     * Ends any open escalation episode once the wire has durably acked something new. Both bounded
     * ride-outs are documented as CONSECUTIVE sweeps, and a durable ack past the watermark is the
     * cluster accepting this drainer - stronger evidence than a role reject or a transport error, both
     * of which already reset these counters. Without it the two per-drain counters span every session of
     * the drain, so a rolling upgrade that delivers between two gap windows accumulates both toward one
     * threshold and quarantines a slot that was still draining.
     * <p>
     * Runs on the drainer thread only, from {@link #run()}'s poll loop, so the plain field reads and
     * writes need no synchronisation. Deliberately NOT called from {@link #connectWithDurableAckRetry()}:
     * a successful connect on its own delivers nothing, and treating it as progress would restore the
     * per-call refill that let a flapping cluster recycle forever.
     *
     * @param acked the engine's current durable-ack watermark
     */
    private void noteAckProgress(long acked) {
        if (acked <= ackProgressWatermark) {
            return;
        }
        ackProgressWatermark = acked;
        capabilityGapAttempts = 0;
        dynamicCredentialAuthAttempts = 0;
        firstDynamicCredentialAuthFailureNanos = 0L;
    }

    @Override
    public void run() {
        runnerThread = Thread.currentThread();
        SlotLock logicalSlotLock = null;
        CursorSendEngine engine = null;
        WebSocketClient client = null;
        CursorWebSocketSendLoop loop = null;
        // Async delivery arm for the drain loop's own SenderError reports. Built
        // only when a sink is installed, and only once per run() -- it outlives
        // the mid-drain loop recycles below, which would otherwise churn a thread
        // per wire session. Closed by the finally, after loop.close(), so errors
        // dispatched during the loop's shutdown still reach the sink.
        SenderErrorDispatcher loopErrorDispatcher = null;
        try {
            // Scanner results are only snapshots. Serialize adoption against
            // a producer's close -> quarantine rename -> fresh-slot recreate
            // transition, then revalidate while that stable parent-anchored
            // lock is held. The slot's own .lock inode moves with a rename and
            // cannot provide this guarantee by itself.
            if (slotPath != null) {
                try {
                    logicalSlotLock = SlotLock.acquireLogical(slotPath);
                } catch (SlotLockContentionException t) {
                    LOG.info("orphan logical slot already locked, skipping: {} ({})",
                            slotPath, t.getMessage());
                    outcome = DrainOutcome.LOCKED_BY_OTHER;
                    return;
                } catch (Exception t) {
                    // Everything else here is LOCAL and pre-adoption: a permission
                    // problem on the shared .slot-locks directory, momentary fd
                    // exhaustion, an unwritable parent. It must NOT reach the outer
                    // catch, which writes the .failed sentinel unconditionally --
                    // OrphanScanner.isCandidateOrphan treats that sentinel as
                    // disqualifying and nothing ever removes it, so a healthy slot
                    // whose real owner later dies would be stranded until an
                    // operator intervened. Report FAILED and let the next scan retry.
                    String msg = t.toString();
                    LOG.warn("drainer could not take the logical slot lock for {}: {}",
                            slotPath, msg, t);
                    lastErrorMessage = msg;
                    outcome = DrainOutcome.FAILED;
                    return;
                }
                if (!OrphanScanner.isCandidateOrphan(slotPath)) {
                    LOG.info("orphan candidate changed before adoption, skipping: {}", slotPath);
                    outcome = DrainOutcome.SUCCESS;
                    return;
                }
            }

            // The engine acquires the directory-local .lock itself. Keep the
            // lock order logical -> local, and release the short-lived logical
            // lock only after the engine has secured stable ownership.
            try {
                try {
                    engine = new CursorSendEngine(slotPath, segmentSizeBytes,
                            sfMaxTotalBytes, CursorSendEngine.DEFAULT_APPEND_DEADLINE_NANOS,
                            syncIntervalNanos);
                } catch (SfSanitizedResidueException first) {
                    // First sight of proven-dead sealed residue: recovery
                    // durably zeroed it BEFORE failing closed, so the chain
                    // on disk is already healed and a .failed sentinel here
                    // would strand a replayable backlog no scan revisits
                    // (the sentinel gates isCandidateOrphan and nothing in
                    // production clears it). Retry once over the healed
                    // chain; the WARN keeps the incident surfaced. Any
                    // failure of the retry is genuine and takes the normal
                    // classification below -- including a repeat of this
                    // type, which the SfRecoveryException arm then treats
                    // as the terminal quarantine a non-sticking heal is.
                    LOG.warn("drainer slot {}: sealed SF residue sanitized during recovery ({}); "
                                    + "retrying engine construction over the healed chain",
                            slotPath, first.getMessage());
                    engine = new CursorSendEngine(slotPath, segmentSizeBytes,
                            sfMaxTotalBytes, CursorSendEngine.DEFAULT_APPEND_DEADLINE_NANOS,
                            syncIntervalNanos);
                }
            } catch (SlotLockContentionException t) {
                LOG.info("orphan slot already locked, skipping: {} ({})",
                        slotPath, t.getMessage());
                outcome = DrainOutcome.LOCKED_BY_OTHER;
                return;
            } catch (SfRecoveryException | MmapSegmentCorruptionException t) {
                // The durable chain itself is proven corrupt or incomplete.
                // Repeated scans cannot repair it, so preserve the terminal
                // quarantine path in the outer catch below.
                throw t;
            } catch (UnreplayableSlotException t) {
                // The constructor assigns this.slotLock (CursorSendEngine's own
                // .lock, taken under SlotLock.acquire) before the try that opens
                // the ring, so this throw proves the ring was opened under that
                // lock -- adoption happened, even though the local `engine`
                // reference here is still null. Quarantine explicitly instead of
                // falling into the retryable catch below: the verdict this type
                // carries is that the slot's symbol dictionary cannot be rebuilt
                // from ANY source, which no number of retries changes. Placed
                // after the SfSanitizedResidueException retry and before the
                // catch-all so an operational failure -- which must NOT
                // permanently quarantine an orphan slot -- still lands on the
                // retryable arm.
                String msg = t.getMessage();
                LOG.error("drainer slot {} is unreplayable, quarantining: {}", slotPath, msg);
                lastErrorMessage = msg;
                String reason = "unreplayable: " + msg;
                OrphanScanner.markFailed(slotPath, reason);
                dispatchDataLoss(reason);
                outcome = DrainOutcome.FAILED;
                return;
            } catch (Exception t) {
                // Every other pre-publication construction exception is
                // retryable: setup I/O, resource pressure, unexpected setup
                // faults, and future operational failures do not prove durable
                // data corruption. In particular SfOperationalException lands
                // here (it extends IllegalStateException), which is exactly
                // where it must land -- an EMFILE/ENOMEM during setup must
                // never permanently quarantine an orphan slot. The constructor
                // has closed partial resources; SlotLock retains and retries any
                // unconfirmed unlock. Leave no .failed sentinel for the next
                // orphan scan. Error deliberately escapes to the outer Error
                // path: it is observable after teardown but cannot quarantine
                // intact data. This path retries on every orphan scan, so the
                // log line is the ONLY diagnostic a deterministic bug (e.g. an
                // unexpected NPE, whose getMessage() is null) ever produces:
                // attach the throwable for the stack trace and carry
                // class+message into the telemetry surface, mirroring the outer
                // setup-failure catch below.
                String msg = t.toString();
                LOG.warn("drainer setup temporarily unavailable for slot {}: {}",
                        slotPath, msg, t);
                lastErrorMessage = msg;
                outcome = DrainOutcome.FAILED;
                return;
            }
            engineForTesting = engine;
            if (logicalSlotLock != null) {
                logicalSlotLock.close();
                logicalSlotLock = null;
            }
            // A recovered deferred-only tail is an aborted transaction and can
            // be retired locally once everything below it is already ACKed.
            // Do this before opening a socket: auth/upgrade failures must not
            // quarantine a slot that has no wire-visible work left.
            engine.retireRecoveredOrphanTailIfReady();
            long target = engine.publishedFsn();
            if (engine.ackedFsn() >= target) {
                LOG.info("orphan slot already drained: {} (acked={} target={})",
                        slotPath, engine.ackedFsn(), target);
                outcome = DrainOutcome.SUCCESS;
                return;
            }
            // Seed the progress watermark from what a previous run already durably acked, so only acks
            // THIS drain earns count as progress. Seeding from the -1 field default would make the first
            // poll of a partially-drained slot read as progress and hand back a budget the initial connect
            // had legitimately spent.
            ackProgressWatermark = engine.ackedFsn();
            client = connectWithDurableAckRetry();
            if (client == null) {
                // outcome already set (FAILED or STOPPED); markFailed sentinel
                // already dropped on the FAILED path.
                return;
            }
            // Read the sink once: like `listener` it is volatile because the pool
            // applies it at submit time and it is consumed on the drainer thread.
            SenderErrorHandler sink = errorSink;
            if (sink != null) {
                // The I/O thread must never run the sink inline -- it is caller-supplied
                // code and may block -- so it reaches the sink through the same bounded,
                // drop-oldest, off-thread arm the foreground sender uses.
                //
                // TERMINAL is dropped on the way through: on an ORPHAN loop it does not
                // mean what it means to a foreground producer. It is the loop handing the
                // slot back to this drainer, which then decides -- ride the fault out and
                // finish the drain, or quarantine and report the abandonment itself with
                // dispatchDataLoss. Forwarding it would announce a dead producer for a
                // rotating credential the very next sweep accepts, and would double-report
                // the quarantine the drainer already names. Everything the loop rides out
                // (RETRIABLE / RETRIABLE_OTHER) has no such owner and is forwarded verbatim.
                loopErrorDispatcher = new SenderErrorDispatcher(
                        err -> {
                            if (err.getAppliedPolicy() != SenderError.Policy.TERMINAL) {
                                // This sink belongs to the live sender, while err's FSNs belong to the orphan
                                // engine being drained. Strip that foreign correlation span before forwarding;
                                // otherwise an operator can join it to unrelated live rows with the same FSNs.
                                sink.onError(new SenderError(
                                        err.getCategory(),
                                        err.getAppliedPolicy(),
                                        err.getServerStatusByte(),
                                        err.getServerMessage(),
                                        err.getMessageSequence(),
                                        SenderError.NO_MESSAGE_SEQUENCE,
                                        SenderError.NO_MESSAGE_SEQUENCE,
                                        err.getTableName(),
                                        err.getDetectedAtNanos()));
                            }
                        },
                        SenderErrorDispatcher.DEFAULT_CAPACITY, "qdb-sf-drainer-error-dispatcher");
            }

            // One iteration per wire session. Re-entered on either of the two
            // RECOVERABLE mid-drain terminals the recycle branch below tests
            // for -- a durable-ack CAPABILITY gap, or a 401/403 against a
            // ROTATING credential. Both are conditions a later sweep can clear
            // (a rolling upgrade settling; the next pulled token being
            // accepted), so neither may quarantine on its first sweep the way
            // the initial-connect path never does; connectWithDurableAckRetry()
            // owns the bounded budget for each. Every other wire error still
            // quarantines the slot without re-entering. The engine stays alive
            // across sessions (it holds the slot lock; only loop + client are
            // recycled), and target remains valid -- the slot is orphaned,
            // nothing appends to it.
            drain:
            while (!stopRequested) {
                loop = new CursorWebSocketSendLoop(
                        client, engine,
                        0L,
                        clientFactory,
                        reconnectInitialBackoffMillis,
                        reconnectMaxBackoffMillis,
                        durableAckTiers,
                        durableAckKeepaliveIntervalMillis,
                        maxHeadFrameRejections,
                        poisonMinEscalationWindowMillis,
                        catchUpCapGapMinEscalationWindowMillis,
                        CursorWebSocketSendLoop.ReconnectPolicy.ORPHAN,
                        0L);
                // Without this the loop's ridden-out reports -- above all
                // "credential-unavailable", the one endpoint-policy failure an ORPHAN
                // loop retries rather than latching -- are dispatched into a null, and
                // the outage is announced only by a throttled slf4j WARN, which is a
                // NOP in an app with no binding configured. The foreground sender wires
                // the same arm (QwpWebSocketSender.ensureConnected, where it builds the
                // loop); an orphan drainer rides out the same faults and
                // must be just as observable, or a revoked token reads as a disk-sizing
                // problem once SF fills. Null when no sink is installed, which
                // setErrorDispatcher accepts and dispatchError treats as before.
                loop.setErrorDispatcher(loopErrorDispatcher);
                loop.start();

                while (!stopRequestedOrInterrupted()) {
                    long acked = engine.ackedFsn();
                    noteAckProgress(acked);
                    this.ackedFsn = acked;
                    if (acked >= target) {
                        outcome = DrainOutcome.SUCCESS;
                        LOG.info("drainer fully drained slot {} (target={}, acked={})",
                                slotPath, target, acked);
                        return;
                    }
                    Consumer<CursorWebSocketSendLoop> afterAckPollHook = afterAckPollHookForTesting;
                    if (afterAckPollHook != null) {
                        afterAckPollHook.accept(loop);
                    }
                    try {
                        loop.checkError();
                    } catch (Throwable t) {
                        // The I/O loop latches a JVM/programming Error inside a
                        // LineSenderException so checkError() can cross the
                        // thread boundary. Preserve the original Error contract:
                        // no wire quarantine, tear down, then propagate it.
                        if (t instanceof Error) {
                            throw (Error) t;
                        }
                        if (t.getCause() instanceof Error) {
                            throw (Error) t.getCause();
                        }
                        if (loop.capabilityGapTerminal() != null || loop.authTerminal() != null
                                || loop.discoveryRefusedTerminal() != null) {
                            // The I/O thread publishes a durable ack before it latches a later terminal.
                            // That publication can land after the poll at the top of this iteration but
                            // before checkError() observes the terminal. Re-read here so recycling the wire
                            // cannot carry a spent escalation budget across progress we actually made.
                            long ackedAfterTerminal = engine.ackedFsn();
                            noteAckProgress(ackedAfterTerminal);
                            this.ackedFsn = ackedAfterTerminal;
                            if (ackedAfterTerminal >= target) {
                                outcome = DrainOutcome.SUCCESS;
                                LOG.info("drainer fully drained slot {} before recoverable terminal "
                                                + "(target={}, acked={})",
                                        slotPath, target, ackedAfterTerminal);
                                return;
                            }
                            if (loop.discoveryRefusedTerminal() != null) {
                                stopOnDiscoveryRefusal(loop.discoveryRefusedTerminal());
                                return;
                            }
                            // Mid-drain RECOVERABLE terminal: recycle the wire, NOT
                            // the slot. connectWithDurableAckRetry() owns the matching
                            // bounded budget and drops the sentinel itself if the
                            // condition persists, so a fault that heals -- a rolling
                            // upgrade settling, or a rotating credential's next token
                            // being accepted -- never abandons replayable data on its
                            // first sweep. The loop's own failed sweep is not counted
                            // toward the fresh budget -- an off-by-one immaterial at
                            // either budget. Two classes route here:
                            //   - capability gap (no durable ack, or an owned_by the
                            //     endpoint did not confirm): the 16 consecutive-sweep /
                            //     wall-clock settle budget.
                            //   - rotating-credential 401/403 (authTerminal): the
                            //     DEFAULT_MAX_DYNAMIC_CREDENTIAL_AUTH_ATTEMPTS ride-out.
                            //     Only an ORPHAN loop with a dynamic credential sets it;
                            //     a constant credential stays fatal and quarantines below.
                            if (loop.authTerminal() != null) {
                                LOG.warn("drainer slot {}: rotating credential rejected mid-drain ({}), "
                                                + "re-entering the rotating-401 ride-out",
                                        slotPath, t.getMessage());
                            } else {
                                LOG.warn("drainer slot {}: capability gap "
                                                + "mid-drain ({}), re-entering settle budget",
                                        slotPath, t.getMessage());
                            }
                            try {
                                loop.close();
                            } catch (Throwable closeFailure) {
                                // Interrupted shutdown mid-recycle (pool
                                // shutdownNow): the old I/O thread is still
                                // alive, so opening a new wire session against
                                // the same engine would race its exit — and
                                // closing the client under a possibly mid-send
                                // thread risks SEGV. Bail out; the finally
                                // re-runs loop.close(), which re-signals the
                                // failed stop and routes client/engine
                                // teardown to the delegation protocol there.
                                LOG.warn("drainer slot {}: stop requested mid-recycle and the "
                                                + "I/O thread did not stop ({}); abandoning recycle",
                                        slotPath, closeFailure.getMessage());
                                outcome = stopRequested ? DrainOutcome.STOPPED : DrainOutcome.FAILED;
                                return;
                            }
                            try {
                                client.close();
                            } catch (Throwable ignored) {
                            }
                            loop = null;
                            client = connectWithDurableAckRetry();
                            if (client == null) {
                                // outcome already set (FAILED after budget
                                // exhaustion, or STOPPED); sentinel handled.
                                return;
                            }
                            continue drain;
                        }
                        String msg = t.getMessage();
                        LOG.error("drainer wire error for slot {}: {}", slotPath, msg);
                        lastErrorMessage = msg;
                        String reason = "wire: " + msg;
                        OrphanScanner.markFailed(slotPath, reason);
                        dispatchDataLoss(reason);
                        outcome = DrainOutcome.FAILED;
                        return;
                    }
                    java.util.concurrent.locks.LockSupport.parkNanos(POLL_NANOS);
                }
                // Inner loop exits only on stopRequested; fall through to the
                // outer condition, which is false for the same reason.
            }
            outcome = DrainOutcome.STOPPED;
        } catch (Error t) {
            // Resource pressure and JVM/programming failures prove neither
            // durable corruption nor a terminal server response. Log the Error
            // best-effort, but never let a secondary logging failure (especially
            // under OOME) mask the original Error or prevent teardown.
            try {
                LOG.error("drainer failed with Error for slot {}", slotPath, t);
            } catch (Throwable ignored) {
            }
            lastErrorMessage = t.getMessage();
            outcome = DrainOutcome.FAILED;
            throw t;
        } catch (Throwable t) {
            String msg = t.getMessage();
            if (slotPath != null) {
                // Real orphan slot: a setup failure means unacked data on disk
                // could not be drained to the server -- a durability concern
                // that stays at ERROR so operators see it.
                LOG.error("drainer setup failed for slot {}: {}", slotPath, msg, t);
            } else if (LOG.isDebugEnabled()) {
                // Only @TestOnly drainers carry a null slot (zero segment size);
                // they fast-fail by design and would otherwise flood CI logs.
                // The isDebugEnabled() guard avoids the varargs array and the
                // message formatting when DEBUG is off, so it makes no garbage.
                LOG.debug("drainer setup failed for slot {}: {}", slotPath, msg, t);
            }
            lastErrorMessage = msg;
            // Everything reaching here is terminal by construction, so the
            // sentinel is unconditional -- notably SfRecoveryException and
            // MmapSegmentCorruptionException, which the construction catch
            // deliberately rethrows for exactly this treatment. A null engine
            // does NOT mean "pre-adoption" for those: CursorSendEngine assigns
            // its slotLock field before the try that opens the ring, so the
            // throw proves the ring was opened under the slot lock.
            //
            // The retryable, pre-adoption failures never get this far: lock
            // contention, operational setup errors and the logical-lock
            // acquisition above all return on their own typed arms without a
            // sentinel. That matters because OrphanScanner.isCandidateOrphan
            // treats .failed as disqualifying and nothing ever removes it, so a
            // sentinel on a transient failure would strand a healthy slot's
            // unacked data once its real owner died.
            String reason = "setup: " + msg;
            try {
                OrphanScanner.markFailed(slotPath, reason);
            } catch (Throwable ignored) {
                // best-effort
            }
            dispatchDataLoss(reason);
            outcome = DrainOutcome.FAILED;
        } finally {
            boolean ioThreadStopped = true;
            if (loop != null) {
                try {
                    loop.close();
                } catch (Throwable e) {
                    // The loop's I/O thread would not stop — close() was
                    // interrupted (the pool's shutdownNow path) while the
                    // thread sat in a blocking native connect/send that
                    // neither unpark nor interrupt cancels. Freeing the
                    // client's buffers or unmapping the engine now would
                    // race the live thread (C5 SEGV); both are delegated to
                    // the thread's own exit path below.
                    ioThreadStopped = false;
                    LOG.warn("drainer slot {}: I/O thread did not stop during close ({}); "
                                    + "delegating client/engine teardown to its exit path",
                            slotPath, e.getMessage());
                }
            }
            if (loopErrorDispatcher != null) {
                // After loop.close() so anything the I/O loop reported on its way
                // out is still admitted, and before the sink can outlive this run.
                // Safe on the failed-stop path above too: a still-live I/O thread's
                // later offer() is rejected by the closed dispatcher rather than
                // resurrecting its delivery thread.
                //
                // Interrupt-neutral for this ONE call, then restored. Everything above
                // deliberately runs with the flag set -- stopRequestedOrInterrupted() leaves
                // it so loop.close()'s latch await throws rather than blocking on a wedged
                // I/O thread -- but SenderErrorDispatcher.close() drains by joining its
                // delivery thread against a refreshed deadline, and its catch re-asserts the
                // flag before looping. Arriving with the flag set makes Thread.join(millis)
                // throw on arrival on every pass, so the loop BUSY-SPINS for as long as the
                // delivery thread stays alive, capped at the 100ms drain deadline.
                //
                // It still drains correctly -- join() returns normally the moment the thread
                // is no longer alive, so neither the wait's duration nor which errors get
                // delivered changes. What changes is the cost: measured at 15k-53k join
                // attempts, one core pinned for that window, per closing drainer, and
                // max_background_drainers is 4 by default. Same clear-and-restore the sibling
                // teardowns use (QueryWorker.shutdown, QwpQueryClient.close,
                // QwpWebSocketSender.close).
                final boolean wasInterrupted = Thread.interrupted();
                try {
                    loopErrorDispatcher.close();
                } catch (Throwable e) {
                    LOG.warn("drainer slot {}: error dispatcher close failed ({})",
                            slotPath, e.getMessage());
                } finally {
                    if (wasInterrupted) {
                        Thread.currentThread().interrupt();
                    }
                }
            }
            if (client != null && ioThreadStopped) {
                // Skipped on a failed stop: the thread may be mid-send on
                // this very client; ioLoop's finally closes the loop's
                // current client (this one, unless a reconnect swapped it —
                // in which case swapClient already closed this reference).
                try {
                    client.close();
                } catch (Throwable ignored) {
                }
            }
            if (engine != null) {
                // Failed-stop hand-off: delegateEngineClose() makes the I/O
                // thread run engine.close() strictly after its last engine
                // access, releasing the slot lock as soon as the stuck wire
                // call resolves — deferred teardown, never abandoned. The
                // false return covers the race where the thread exited
                // between the failed close() and now: then it is safe (and
                // necessary) to close the engine here.
                if (ioThreadStopped || !loop.delegateEngineClose()) {
                    try {
                        // engine.close() releases the slot lock too.
                        engine.close();
                    } catch (Throwable ignored) {
                    }
                } else {
                    LOG.warn("drainer slot {}: engine close delegated to the I/O thread; "
                            + "slot lock releases when it exits", slotPath);
                }
            }
            if (logicalSlotLock != null) {
                logicalSlotLock.close();
            }
            // Don't let a later requestStop() unpark an unrelated task that
            // the pool's executor may have scheduled onto this same thread.
            runnerThread = null;
        }
    }

    public SenderErrorHandler getErrorSink() {
        return errorSink;
    }

    public void setErrorSink(SenderErrorHandler errorSink) {
        this.errorSink = errorSink;
    }

    /**
     * Plug an observer for durable-ack-related events. {@code null} clears
     * any previously installed listener. See {@link BackgroundDrainerListener}
     * for thread-safety contract.
     */
    public void setListener(BackgroundDrainerListener listener) {
        this.listener = listener;
    }

    /** Terminal state of a drainer's run. */
    public enum DrainOutcome {
        PENDING,
        LOCKED_BY_OTHER,
        SUCCESS,
        FAILED,
        STOPPED
    }
}
