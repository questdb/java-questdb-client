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

package io.questdb.client.test.cutlass.qwp.client.managed;

import io.questdb.client.cutlass.qwp.client.QwpManagedDiscoveryUnavailableException;
import io.questdb.client.cutlass.qwp.client.managed.CoordinatorWatchStateMachine;
import io.questdb.client.cutlass.qwp.client.managed.ManagedBinding;
import io.questdb.client.cutlass.qwp.client.managed.ManagedConnectFencer;
import io.questdb.client.cutlass.qwp.client.managed.ManagedCursor;
import io.questdb.client.cutlass.qwp.client.managed.ManagedDiscoveryClient;
import io.questdb.client.cutlass.qwp.client.managed.ManagedGrantRef;
import io.questdb.client.cutlass.qwp.client.managed.ManagedIncarnation;
import io.questdb.client.cutlass.qwp.client.managed.ManagedIntentRef;
import io.questdb.client.cutlass.qwp.client.managed.ManagedProtocolException;
import io.questdb.client.cutlass.qwp.client.managed.ManagedScope;
import org.junit.Assert;
import org.junit.Test;

import java.io.IOException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

public class ManagedConnectFencerTest {

    private static final String AUTH_ID = "11111111-1111-4111-8111-111111111111";
    private static final String DB_ID = "44444444-4444-4444-8444-444444444444";
    private static final String DIGEST_AA = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa";
    private static final String DIGEST_BB = "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb";
    private static final String NODE_A = "22222222-2222-4222-8222-222222222222";
    private static final String NODE_B = "33333333-3333-4333-8333-333333333333";

    @Test
    public void testDelayedLookupDiscardedAndInFlightConnectCancelledOnWithdrawal() {
        ManagedConnectFencer fencer = new ManagedConnectFencer();
        ManagedBinding bindingA = bindingFor(NODE_A, 1L, 1L, "wss://qdb-a.internal:9000/write/v4");
        ManagedBinding bindingB = bindingFor(NODE_B, 2L, 2L, "wss://qdb-b.internal:9000/write/v4");

        // Fresh lookup at index 10 starts an in-flight connect to A.
        ManagedCursor c10 = new ManagedCursor(AUTH_ID, DB_ID, 1L, 1L, 10L);
        ManagedConnectFencer.ConnectAttempt attemptA = fencer.beginConnect(
                ManagedDiscoveryClient.LookupResult.active(bindingA, c10)
        );
        AtomicInteger cancelCount = new AtomicInteger(0);
        attemptA.registerCancelCallback(cancelCount::incrementAndGet);
        Assert.assertFalse(attemptA.isCancelled());

        // Newer watch withdrawal arrives at index 11 -> cancels attemptA immediately!
        ManagedCursor c11 = new ManagedCursor(AUTH_ID, DB_ID, 1L, 1L, 11L);
        Assert.assertTrue(fencer.observeProjection(c11, ManagedDiscoveryClient.WatchProjection.noActive("superseded")));
        Assert.assertTrue(attemptA.isCancelled());
        Assert.assertEquals(1, cancelCount.get());

        // Delayed older Active(A, index 10) lookup arrives AFTER withdrawal -> MUST be discarded!
        try {
            fencer.beginConnect(ManagedDiscoveryClient.LookupResult.active(bindingA, c10));
            Assert.fail("delayed older lookup must be rejected");
        } catch (QwpManagedDiscoveryUnavailableException e) {
            Assert.assertEquals(
                    QwpManagedDiscoveryUnavailableException.Reason.SUPERSEDED_BY_NEWER_OBSERVATION,
                    e.getReason()
            );
        }

        // Fresh lookup at index 12 authorizes B; newer replacement binding at 13 cancels it too.
        ManagedCursor c12 = new ManagedCursor(AUTH_ID, DB_ID, 1L, 1L, 12L);
        ManagedConnectFencer.ConnectAttempt attemptB = fencer.beginConnect(
                ManagedDiscoveryClient.LookupResult.active(bindingB, c12)
        );
        Assert.assertFalse(attemptB.isCancelled());

        // Same binding at newer index 13 does NOT cancel attemptB.
        ManagedCursor c13 = new ManagedCursor(AUTH_ID, DB_ID, 1L, 1L, 13L);
        Assert.assertTrue(fencer.observeProjection(c13, ManagedDiscoveryClient.WatchProjection.active(bindingB)));
        Assert.assertFalse(attemptB.isCancelled());

        // Different binding at newer index 14 cancels attemptB.
        ManagedCursor c14 = new ManagedCursor(AUTH_ID, DB_ID, 1L, 1L, 14L);
        Assert.assertTrue(fencer.observeProjection(c14, ManagedDiscoveryClient.WatchProjection.active(bindingA)));
        Assert.assertTrue(attemptB.isCancelled());
    }

    @Test
    public void testNewerLookupCancelsConnectToSupersededPrimary() {
        ManagedBinding bindingA = bindingFor(NODE_A, 1L, 1L, "wss://qdb-a.internal:9000/write/v4");
        ManagedBinding bindingB = bindingFor(NODE_B, 2L, 2L, "wss://qdb-b.internal:9000/write/v4");
        ManagedConnectFencer fencer = new ManagedConnectFencer();
        AtomicInteger cancelCount = new AtomicInteger();
        ManagedConnectFencer.ConnectAttempt attemptA = fencer.beginConnect(ManagedDiscoveryClient.LookupResult.active(
                bindingA, new ManagedCursor(AUTH_ID, DB_ID, 1L, 1L, 10L)));
        attemptA.registerCancelCallback(cancelCount::incrementAndGet);

        // The lookup of another connect, of a background drainer for example, still names A.
        ManagedConnectFencer.ConnectAttempt sameA = fencer.beginConnect(ManagedDiscoveryClient.LookupResult.active(
                bindingA, new ManagedCursor(AUTH_ID, DB_ID, 1L, 1L, 11L)));
        Assert.assertFalse(attemptA.isCancelled());

        ManagedConnectFencer.ConnectAttempt attemptB = fencer.beginConnect(ManagedDiscoveryClient.LookupResult.active(
                bindingB, new ManagedCursor(AUTH_ID, DB_ID, 1L, 1L, 12L)));
        Assert.assertTrue(attemptA.isCancelled());
        Assert.assertTrue(sameA.isCancelled());
        Assert.assertEquals(1, cancelCount.get());
        Assert.assertFalse(attemptB.isCancelled());
    }

    @Test
    public void testTermRegressionPropagatesInFencerInsteadOfBeingSuppressed() {
        ManagedConnectFencer fencer = new ManagedConnectFencer();
        ManagedBinding bindingA = bindingFor(NODE_A, 1L, 1L, "wss://qdb-a.internal:9000/write/v4");
        ManagedBinding bindingB = bindingFor(NODE_B, 2L, 2L, "wss://qdb-b.internal:9000/write/v4");

        // Establish high-water at (term=5, index=10).
        ManagedCursor highWater = new ManagedCursor(AUTH_ID, DB_ID, 5L, 1L, 10L);
        ManagedConnectFencer.ConnectAttempt attempt = fencer.beginConnect(
                ManagedDiscoveryClient.LookupResult.active(bindingA, highWater)
        );
        fencer.finishAttempt(attempt);

        // Higher index with LOWER term is Raft history corruption (TERM_REGRESSION), not a delayed older observation.
        ManagedCursor corrupted = new ManagedCursor(AUTH_ID, DB_ID, 4L, 1L, 11L);
        try {
            fencer.beginConnect(ManagedDiscoveryClient.LookupResult.active(bindingB, corrupted));
            Assert.fail("beginConnect(ACTIVE) must propagate TERM_REGRESSION");
        } catch (ManagedProtocolException e) {
            Assert.assertEquals(ManagedProtocolException.Kind.TERM_REGRESSION, e.getKind());
        }
        try {
            fencer.beginConnect(ManagedDiscoveryClient.LookupResult.noActive("draining", corrupted));
            Assert.fail("beginConnect(NO_ACTIVE) must propagate TERM_REGRESSION");
        } catch (ManagedProtocolException e) {
            Assert.assertEquals(ManagedProtocolException.Kind.TERM_REGRESSION, e.getKind());
        }
        try {
            fencer.observeProjection(corrupted, ManagedDiscoveryClient.WatchProjection.active(bindingB));
            Assert.fail("observeProjection must propagate TERM_REGRESSION");
        } catch (ManagedProtocolException e) {
            Assert.assertEquals(ManagedProtocolException.Kind.TERM_REGRESSION, e.getKind());
        }
    }

    @Test
    public void testLookupFailureIsNamedForWhatItIs() {
        IOException refusedSocket = new IOException("Connection refused");
        String noPrimary = "managed discovery failed: no listed coordinator can name the primary (is the cluster initialized with a policy,"
                + " its quorum up and its leader listed?)";
        Object[][] cases = {
                // lookup, reason, code, message, cause
                {ManagedDiscoveryClient.LookupResult.unavailable("authority_unavailable"),
                        QwpManagedDiscoveryUnavailableException.Reason.QUORUM_UNAVAILABLE, "authority_unavailable",
                        noPrimary + "; refusing cached fallback", null},
                {ManagedDiscoveryClient.LookupResult.unavailable(null),
                        QwpManagedDiscoveryUnavailableException.Reason.QUORUM_UNAVAILABLE, "authority_unavailable",
                        noPrimary + "; refusing cached fallback", null},
                {ManagedDiscoveryClient.LookupResult.unavailable(""),
                        QwpManagedDiscoveryUnavailableException.Reason.QUORUM_UNAVAILABLE, "authority_unavailable",
                        noPrimary + "; refusing cached fallback", null},
                {ManagedDiscoveryClient.LookupResult.unavailable("authority_unavailable", true, "coordinator c1:9012 replied authority_unavailable", null),
                        QwpManagedDiscoveryUnavailableException.Reason.QUORUM_UNAVAILABLE, "authority_unavailable",
                        noPrimary + ": coordinator c1:9012 replied authority_unavailable; refusing cached fallback", null},
                {ManagedDiscoveryClient.LookupResult.unavailable("authority_unavailable", false, "coordinator c1:9012 could not be reached", refusedSocket),
                        QwpManagedDiscoveryUnavailableException.Reason.LOOKUP_FAILED, "authority_unavailable",
                        "managed discovery failed: coordinator c1:9012 could not be reached; refusing cached fallback", refusedSocket},
                {ManagedDiscoveryClient.LookupResult.unavailable("capacity_exhausted"),
                        QwpManagedDiscoveryUnavailableException.Reason.LOOKUP_FAILED, "capacity_exhausted",
                        "managed discovery unavailable (capacity_exhausted); refusing cached fallback", null},
                {null,
                        QwpManagedDiscoveryUnavailableException.Reason.LOOKUP_FAILED, "authority_unavailable",
                        "managed discovery lookup returned null", null},
                {ManagedDiscoveryClient.LookupResult.refused("not_authorized"),
                        QwpManagedDiscoveryUnavailableException.Reason.REFUSED, "not_authorized",
                        "managed discovery refused (not_authorized)", null},
                {ManagedDiscoveryClient.LookupResult.refused("not_authorized", null),
                        QwpManagedDiscoveryUnavailableException.Reason.REFUSED, "not_authorized",
                        "managed discovery refused (not_authorized)", null},
                {ManagedDiscoveryClient.LookupResult.refused("not_authorized", "binding_unverified"),
                        QwpManagedDiscoveryUnavailableException.Reason.REFUSED, "not_authorized",
                        "managed discovery refused (not_authorized): binding_unverified", null},
                {ManagedDiscoveryClient.LookupResult.refused("not_authorized", "binding_unverified", "coordinator c1:9012 replied binding_unverified", refusedSocket),
                        QwpManagedDiscoveryUnavailableException.Reason.REFUSED, "not_authorized",
                        "managed discovery refused (not_authorized): coordinator c1:9012 replied binding_unverified", refusedSocket},
        };
        for (int i = 0; i < cases.length; i++) {
            try {
                new ManagedConnectFencer().beginConnect((ManagedDiscoveryClient.LookupResult) cases[i][0]);
                Assert.fail("case " + i + " must not authorize a connect");
            } catch (QwpManagedDiscoveryUnavailableException e) {
                Assert.assertEquals("case " + i, cases[i][1], e.getReason());
                Assert.assertEquals("case " + i, cases[i][2], e.getCode());
                Assert.assertEquals("case " + i, cases[i][3], e.getMessage());
                Assert.assertSame("case " + i, cases[i][4], e.getCause());
            }
        }

        ManagedCursor cursor = new ManagedCursor(AUTH_ID, DB_ID, 1L, 1L, 1L);
        Assert.assertEquals("none", ManagedDiscoveryClient.LookupResult.noActive(null, cursor).reason());

        // The attempt's detail does not change which answer it is, but who said "unavailable" does.
        ManagedDiscoveryClient.LookupResult quorumLoss = ManagedDiscoveryClient.LookupResult.unavailable("authority_unavailable");
        ManagedDiscoveryClient.LookupResult quorumLossAtC1 =
                ManagedDiscoveryClient.LookupResult.unavailable("authority_unavailable", true, "c1", refusedSocket);
        Assert.assertEquals(quorumLoss, quorumLossAtC1);
        Assert.assertEquals(quorumLoss.hashCode(), quorumLossAtC1.hashCode());
        Assert.assertNotEquals(quorumLoss, ManagedDiscoveryClient.LookupResult.unavailable("authority_unavailable", false, "c1", refusedSocket));
    }

    @Test
    public void testUnavailableNeverFallsBackToCachedRoute() {
        ManagedConnectFencer fencer = new ManagedConnectFencer();
        ManagedBinding bindingA = bindingFor(NODE_A, 1L, 1L, "wss://qdb-a.internal:9000/write/v4");
        ManagedCursor c10 = new ManagedCursor(AUTH_ID, DB_ID, 1L, 1L, 10L);

        ManagedConnectFencer.ConnectAttempt attempt = fencer.beginConnect(
                ManagedDiscoveryClient.LookupResult.active(bindingA, c10)
        );
        fencer.finishAttempt(attempt);

        try {
            fencer.beginConnect(ManagedDiscoveryClient.LookupResult.unavailable("authority_unavailable"));
            Assert.fail("unavailable lookup must never return a cached connect attempt");
        } catch (QwpManagedDiscoveryUnavailableException e) {
            Assert.assertEquals(QwpManagedDiscoveryUnavailableException.Reason.QUORUM_UNAVAILABLE, e.getReason());
        }
    }

    @Test
    public void testWatchStateMachineDuplicatesStreamIdRestartGapsAndSilenceStaleness() {
        ManagedScope scope = new ManagedScope(AUTH_ID, "prod", "sha256:" + DIGEST_AA);
        CoordinatorWatchStateMachine sm = new CoordinatorWatchStateMachine(scope, DB_ID, 30_000L);
        ManagedBinding bindingA = bindingFor(NODE_A, 1L, 1L, "wss://qdb-a.internal:9000/write/v4");
        ManagedBinding bindingB = bindingFor(NODE_B, 2L, 2L, "wss://qdb-b.internal:9000/write/v4");

        long t0 = 1_000_000_000L;
        ManagedCursor c9 = new ManagedCursor(AUTH_ID, DB_ID, 1L, 1L, 9L);
        ManagedCursor c10 = new ManagedCursor(AUTH_ID, DB_ID, 1L, 1L, 10L);
        sm.onSnapshot(c10, ManagedDiscoveryClient.WatchProjection.active(bindingA), t0);
        Assert.assertFalse(sm.isViewStale());

        // Exact duplicate ignored (valid event whose previous_cursor < cursor and identical payload)
        Assert.assertEquals(
                CoordinatorWatchStateMachine.EventAction.IGNORED_DUPLICATE,
                sm.onEvent("stream-1", c9, c10, ManagedDiscoveryClient.WatchProjection.active(bindingA), t0 + 1_000L)
        );

        // 29.9s silence -> still fresh
        Assert.assertFalse(sm.checkSilence(t0 + TimeUnit.MILLISECONDS.toNanos(29_900L)));
        Assert.assertFalse(sm.isViewStale());

        // 30.0s silence -> transitions to stale once
        Assert.assertTrue(sm.checkSilence(t0 + TimeUnit.MILLISECONDS.toNanos(30_000L)));
        Assert.assertTrue(sm.isViewStale());
        Assert.assertFalse(sm.checkSilence(t0 + TimeUnit.MILLISECONDS.toNanos(40_000L)));

        // Valid contiguous event clears stale flag
        ManagedCursor c15 = new ManagedCursor(AUTH_ID, DB_ID, 1L, 1L, 15L);
        long t1 = t0 + TimeUnit.MILLISECONDS.toNanos(41_000L);
        Assert.assertEquals(
                CoordinatorWatchStateMachine.EventAction.DELIVERED,
                sm.onEvent("stream-1", c10, c15, ManagedDiscoveryClient.WatchProjection.active(bindingB), t1)
        );
        Assert.assertFalse(sm.isViewStale());
        Assert.assertEquals(c15, sm.currentCursor());

        // Server restart (stream_id changes) -> RESNAPSHOT_REQUIRED and view discarded!
        ManagedCursor c20 = new ManagedCursor(AUTH_ID, DB_ID, 1L, 1L, 20L);
        Assert.assertEquals(
                CoordinatorWatchStateMachine.EventAction.RESNAPSHOT_REQUIRED,
                sm.onEvent("stream-2", c15, c20, ManagedDiscoveryClient.WatchProjection.noActive("superseded"), t1 + 1_000L)
        );
        Assert.assertTrue(sm.isResnapshotRequired());
        Assert.assertNull(sm.currentProjection());

        // Resnapshot at c20 restores fresh view; broken previous_cursor triggers resnapshot
        sm.onSnapshot(c20, ManagedDiscoveryClient.WatchProjection.noActive("superseded"), t1 + 2_000L);
        Assert.assertFalse(sm.isResnapshotRequired());
        ManagedCursor c22 = new ManagedCursor(AUTH_ID, DB_ID, 1L, 1L, 22L);
        Assert.assertEquals(
                CoordinatorWatchStateMachine.EventAction.RESNAPSHOT_REQUIRED,
                sm.onEvent("stream-2", c15, c22, ManagedDiscoveryClient.WatchProjection.active(bindingB), t1 + 3_000L)
        );
        Assert.assertTrue(sm.isResnapshotRequired());
    }

    @Test
    public void testWatchStateMachineRejectsNonAdvancingPreviousCursorAndConflictingDuplicate() {
        ManagedScope scope = new ManagedScope(AUTH_ID, "prod", "sha256:" + DIGEST_AA);
        ManagedBinding bindingA = bindingFor(NODE_A, 1L, 1L, "wss://qdb-a.internal:9000/write/v4");
        ManagedBinding bindingB = bindingFor(NODE_B, 2L, 2L, "wss://qdb-b.internal:9000/write/v4");
        long t0 = 1_000_000_000L;
        ManagedCursor c9 = new ManagedCursor(AUTH_ID, DB_ID, 1L, 1L, 9L);
        ManagedCursor c10 = new ManagedCursor(AUTH_ID, DB_ID, 1L, 1L, 10L);
        ManagedCursor c11 = new ManagedCursor(AUTH_ID, DB_ID, 1L, 1L, 11L);

        // 1. previous_cursor == cursor inside an event frame violates strict progression.
        CoordinatorWatchStateMachine sm1 = new CoordinatorWatchStateMachine(scope, DB_ID, 30_000L);
        sm1.onSnapshot(c10, ManagedDiscoveryClient.WatchProjection.active(bindingA), t0);
        try {
            sm1.onEvent("stream-1", c10, c10, ManagedDiscoveryClient.WatchProjection.active(bindingA), t0 + 1L);
            Assert.fail("event with previous_cursor == cursor must throw CONFLICTING_HISTORY");
        } catch (ManagedProtocolException e) {
            Assert.assertEquals(ManagedProtocolException.Kind.CONFLICTING_HISTORY, e.getKind());
        }
        Assert.assertTrue(sm1.isResnapshotRequired());
        Assert.assertNull(sm1.currentProjection());

        // 2. previous_cursor > cursor inside an event frame throws INDEX_REGRESSION and discards view.
        CoordinatorWatchStateMachine sm2 = new CoordinatorWatchStateMachine(scope, DB_ID, 30_000L);
        sm2.onSnapshot(c10, ManagedDiscoveryClient.WatchProjection.active(bindingA), t0);
        try {
            sm2.onEvent("stream-1", c11, c10, ManagedDiscoveryClient.WatchProjection.active(bindingA), t0 + 1L);
            Assert.fail("event with previous_cursor > cursor must throw INDEX_REGRESSION");
        } catch (ManagedProtocolException e) {
            Assert.assertEquals(ManagedProtocolException.Kind.INDEX_REGRESSION, e.getKind());
        }
        Assert.assertTrue(sm2.isResnapshotRequired());
        Assert.assertNull(sm2.currentProjection());

        // 3. Duplicate cursor with conflicting projection payload throws CONFLICTING_HISTORY.
        CoordinatorWatchStateMachine sm3 = new CoordinatorWatchStateMachine(scope, DB_ID, 30_000L);
        sm3.onSnapshot(c10, ManagedDiscoveryClient.WatchProjection.active(bindingA), t0);
        try {
            sm3.onEvent("stream-1", c9, c10, ManagedDiscoveryClient.WatchProjection.active(bindingB), t0 + 1L);
            Assert.fail("duplicate cursor with conflicting projection must throw CONFLICTING_HISTORY");
        } catch (ManagedProtocolException e) {
            Assert.assertEquals(ManagedProtocolException.Kind.CONFLICTING_HISTORY, e.getKind());
        }
        Assert.assertTrue(sm3.isResnapshotRequired());
        Assert.assertNull(sm3.currentProjection());

        // 4. Event whose previous_cursor has null database_id and cursor has bound database_id forces resnapshot.
        CoordinatorWatchStateMachine sm4 = new CoordinatorWatchStateMachine(scope, null, 30_000L);
        ManagedCursor cNull10 = new ManagedCursor(AUTH_ID, null, 1L, 1L, 10L);
        sm4.onSnapshot(cNull10, ManagedDiscoveryClient.WatchProjection.noActive("bootstrap"), t0);
        Assert.assertEquals(
                CoordinatorWatchStateMachine.EventAction.RESNAPSHOT_REQUIRED,
                sm4.onEvent("stream-1", cNull10, c11, ManagedDiscoveryClient.WatchProjection.active(bindingA), t0 + 1L)
        );
        Assert.assertTrue(sm4.isResnapshotRequired());
        Assert.assertNull(sm4.currentProjection());

        // 5. Event with strictly advancing (previous_cursor, cursor) that regresses against currentCursor
        //    must throw INDEX_REGRESSION and discard the view.
        CoordinatorWatchStateMachine sm5 = new CoordinatorWatchStateMachine(scope, DB_ID, 30_000L);
        sm5.onSnapshot(c11, ManagedDiscoveryClient.WatchProjection.active(bindingA), t0);
        try {
            sm5.onEvent("stream-1", c9, c10, ManagedDiscoveryClient.WatchProjection.active(bindingA), t0 + 1L);
            Assert.fail("event regressing against currentCursor must throw INDEX_REGRESSION");
        } catch (ManagedProtocolException e) {
            Assert.assertEquals(ManagedProtocolException.Kind.INDEX_REGRESSION, e.getKind());
        }
        Assert.assertTrue(sm5.isResnapshotRequired());
        Assert.assertNull(sm5.currentProjection());

        // 6. Duplicate cursor whose previous_cursor carries a different database_id (null vs bound)
        //    must return RESNAPSHOT_REQUIRED and discard view.
        CoordinatorWatchStateMachine sm6 = new CoordinatorWatchStateMachine(scope, null, 30_000L);
        ManagedCursor cNull9 = new ManagedCursor(AUTH_ID, null, 1L, 1L, 9L);
        sm6.onSnapshot(c10, ManagedDiscoveryClient.WatchProjection.active(bindingA), t0);
        Assert.assertEquals(
                CoordinatorWatchStateMachine.EventAction.RESNAPSHOT_REQUIRED,
                sm6.onEvent("stream-1", cNull9, c10, ManagedDiscoveryClient.WatchProjection.active(bindingA), t0 + 1L)
        );
        Assert.assertTrue(sm6.isResnapshotRequired());
        Assert.assertNull(sm6.currentProjection());
    }

    @Test
    public void testLowerIndexRaftForksPreInitNoActiveAndConflictingDuplicateProjections() {
        ManagedBinding bindingA = bindingFor(NODE_A, 1L, 1L, "wss://qdb-a.internal:9000/write/v4");
        ManagedBinding bindingB = bindingFor(NODE_B, 2L, 2L, "wss://qdb-b.internal:9000/write/v4");

        // 1. Lower-index Raft fork with higher term: highWater=(term=2, leader=9, index=18) vs (term=3, leader=1, index=15).
        ManagedConnectFencer f1 = new ManagedConnectFencer();
        ManagedCursor hw = new ManagedCursor(AUTH_ID, DB_ID, 2L, 9L, 18L);
        ManagedConnectFencer.ConnectAttempt activeA = f1.beginConnect(ManagedDiscoveryClient.LookupResult.active(bindingA, hw));
        ManagedCursor forkHigherTerm = new ManagedCursor(AUTH_ID, DB_ID, 3L, 1L, 15L);
        try {
            f1.beginConnect(ManagedDiscoveryClient.LookupResult.active(bindingB, forkHigherTerm));
            Assert.fail("lower-index higher-term fork must throw TERM_REGRESSION in beginConnect(ACTIVE)");
        } catch (ManagedProtocolException e) {
            Assert.assertEquals(ManagedProtocolException.Kind.TERM_REGRESSION, e.getKind());
        }
        Assert.assertTrue("fork detection must cancel active connect attempt", activeA.isCancelled());

        try {
            f1.beginConnect(ManagedDiscoveryClient.LookupResult.noActive("draining", forkHigherTerm));
            Assert.fail("lower-index higher-term fork must throw TERM_REGRESSION in beginConnect(NO_ACTIVE)");
        } catch (ManagedProtocolException e) {
            Assert.assertEquals(ManagedProtocolException.Kind.TERM_REGRESSION, e.getKind());
        }
        try {
            f1.observeProjection(forkHigherTerm, ManagedDiscoveryClient.WatchProjection.active(bindingB));
            Assert.fail("lower-index higher-term fork must throw TERM_REGRESSION in observeProjection");
        } catch (ManagedProtocolException e) {
            Assert.assertEquals(ManagedProtocolException.Kind.TERM_REGRESSION, e.getKind());
        }

        // 2. Lower-index Raft fork with conflicting leader_id in the SAME term: (term=2, leader=7, index=15).
        ManagedCursor forkLeader = new ManagedCursor(AUTH_ID, DB_ID, 2L, 7L, 15L);
        try {
            f1.beginConnect(ManagedDiscoveryClient.LookupResult.active(bindingB, forkLeader));
            Assert.fail("lower-index same-term leader conflict must throw CONFLICTING_LEADER_IN_TERM");
        } catch (ManagedProtocolException e) {
            Assert.assertEquals(ManagedProtocolException.Kind.CONFLICTING_LEADER_IN_TERM, e.getKind());
        }
        try {
            f1.observeProjection(forkLeader, ManagedDiscoveryClient.WatchProjection.noActive("draining"));
            Assert.fail("observeProjection must detect same-term leader conflict at lower index");
        } catch (ManagedProtocolException e) {
            Assert.assertEquals(ManagedProtocolException.Kind.CONFLICTING_LEADER_IN_TERM, e.getKind());
        }

        // 3. Delayed pre-init NO_ACTIVE (databaseId=null, index=10) after post-init highWater (databaseId=DB_ID, index=18)
        //    is a valid historical prefix (NOT DATABASE_REGRESSION).
        ManagedCursor preInitStale = new ManagedCursor(AUTH_ID, null, 1L, 1L, 10L);
        Assert.assertFalse(
                "stale pre-init NO_ACTIVE must be ignored by observeProjection",
                f1.observeProjection(preInitStale, ManagedDiscoveryClient.WatchProjection.noActive("bootstrap"))
        );
        try {
            f1.beginConnect(ManagedDiscoveryClient.LookupResult.noActive("bootstrap", preInitStale));
            Assert.fail("NO_ACTIVE lookup must throw NO_ACTIVE_PRIMARY");
        } catch (QwpManagedDiscoveryUnavailableException e) {
            Assert.assertEquals(QwpManagedDiscoveryUnavailableException.Reason.NO_ACTIVE_PRIMARY, e.getReason());
        }

        // 4. Conflicting duplicate-cursor projections at highWater must throw CONFLICTING_HISTORY
        //    and NEVER authorize a dial on a cursor already observed as NO_ACTIVE or another binding.
        ManagedConnectFencer f2 = new ManagedConnectFencer();
        ManagedCursor c10 = new ManagedCursor(AUTH_ID, DB_ID, 1L, 1L, 10L);
        Assert.assertTrue(f2.observeProjection(c10, ManagedDiscoveryClient.WatchProjection.noActive("superseded")));
        try {
            f2.beginConnect(ManagedDiscoveryClient.LookupResult.active(bindingA, c10));
            Assert.fail("ACTIVE lookup conflicting with NO_ACTIVE at duplicate cursor must throw CONFLICTING_HISTORY");
        } catch (ManagedProtocolException e) {
            Assert.assertEquals(ManagedProtocolException.Kind.CONFLICTING_HISTORY, e.getKind());
        }

        // Duplicate-cursor conflict in beginConnect(NO_ACTIVE) cancels active attempt and throws CONFLICTING_HISTORY.
        ManagedConnectFencer f2b = new ManagedConnectFencer();
        ManagedConnectFencer.ConnectAttempt att2b = f2b.beginConnect(ManagedDiscoveryClient.LookupResult.active(bindingA, c10));
        try {
            f2b.beginConnect(ManagedDiscoveryClient.LookupResult.noActive("superseded", c10));
            Assert.fail("NO_ACTIVE lookup conflicting with ACTIVE at duplicate cursor must throw CONFLICTING_HISTORY");
        } catch (ManagedProtocolException e) {
            Assert.assertEquals(ManagedProtocolException.Kind.CONFLICTING_HISTORY, e.getKind());
        }
        Assert.assertTrue("conflicting duplicate-cursor NO_ACTIVE must cancel in-flight attempt", att2b.isCancelled());

        ManagedConnectFencer f3 = new ManagedConnectFencer();
        ManagedConnectFencer.ConnectAttempt att3 = f3.beginConnect(ManagedDiscoveryClient.LookupResult.active(bindingA, c10));
        try {
            f3.observeProjection(c10, ManagedDiscoveryClient.WatchProjection.noActive("superseded"));
            Assert.fail("conflicting duplicate-cursor watch projection must throw CONFLICTING_HISTORY");
        } catch (ManagedProtocolException e) {
            Assert.assertEquals(ManagedProtocolException.Kind.CONFLICTING_HISTORY, e.getKind());
        }
        Assert.assertTrue("conflicting duplicate-cursor projection must cancel in-flight attempt", att3.isCancelled());

        // 5. Equal-index and higher-index Raft forks/conflicts MUST cancel all in-flight connect attempts.
        ManagedConnectFencer f4 = new ManagedConnectFencer();
        ManagedCursor c18 = new ManagedCursor(AUTH_ID, DB_ID, 2L, 9L, 18L);
        ManagedConnectFencer.ConnectAttempt att4a = f4.beginConnect(ManagedDiscoveryClient.LookupResult.active(bindingA, c18));
        ManagedCursor higherTermRegress = new ManagedCursor(AUTH_ID, DB_ID, 1L, 1L, 20L);
        try {
            f4.observeProjection(higherTermRegress, ManagedDiscoveryClient.WatchProjection.active(bindingB));
            Assert.fail("higher-index TERM_REGRESSION must throw");
        } catch (ManagedProtocolException e) {
            Assert.assertEquals(ManagedProtocolException.Kind.TERM_REGRESSION, e.getKind());
        }
        Assert.assertTrue("observeProjection direct TERM_REGRESSION must cancel in-flight attempt", att4a.isCancelled());

        ManagedConnectFencer.ConnectAttempt att4b = f4.beginConnect(ManagedDiscoveryClient.LookupResult.active(bindingA, c18));
        ManagedCursor equalIdxConflict = new ManagedCursor(AUTH_ID, DB_ID, 2L, 7L, 18L);
        try {
            f4.beginConnect(ManagedDiscoveryClient.LookupResult.active(bindingB, equalIdxConflict));
            Assert.fail("equal-index conflicting leader must throw CONFLICTING_HISTORY");
        } catch (ManagedProtocolException e) {
            Assert.assertEquals(ManagedProtocolException.Kind.CONFLICTING_HISTORY, e.getKind());
        }
        Assert.assertTrue("beginConnect(ACTIVE) direct conflict must cancel in-flight attempt", att4b.isCancelled());

        ManagedConnectFencer.ConnectAttempt att4c = f4.beginConnect(ManagedDiscoveryClient.LookupResult.active(bindingA, c18));
        try {
            f4.beginConnect(ManagedDiscoveryClient.LookupResult.noActive("draining", higherTermRegress));
            Assert.fail("beginConnect(NO_ACTIVE) direct TERM_REGRESSION must throw");
        } catch (ManagedProtocolException e) {
            Assert.assertEquals(ManagedProtocolException.Kind.TERM_REGRESSION, e.getKind());
        }
        Assert.assertTrue("beginConnect(NO_ACTIVE) direct TERM_REGRESSION must cancel in-flight attempt", att4c.isCancelled());

        // 6. Forward DATABASE_REGRESSION (databaseId -> null at index > highWater.index) must preserve
        //    Kind.DATABASE_REGRESSION (not inverted INDEX_REGRESSION) and cancel in-flight attempts.
        ManagedConnectFencer.ConnectAttempt att4d = f4.beginConnect(ManagedDiscoveryClient.LookupResult.active(bindingA, c18));
        ManagedCursor forwardDbRegress = new ManagedCursor(AUTH_ID, null, 2L, 9L, 20L);
        try {
            f4.observeProjection(forwardDbRegress, ManagedDiscoveryClient.WatchProjection.noActive("bootstrap"));
            Assert.fail("forward null database_id regression must throw DATABASE_REGRESSION");
        } catch (ManagedProtocolException e) {
            Assert.assertEquals(ManagedProtocolException.Kind.DATABASE_REGRESSION, e.getKind());
        }
        Assert.assertTrue("forward DATABASE_REGRESSION must cancel in-flight attempt", att4d.isCancelled());

        try {
            f4.beginConnect(ManagedDiscoveryClient.LookupResult.noActive("bootstrap", forwardDbRegress));
            Assert.fail("beginConnect(NO_ACTIVE) forward null database_id regression must throw DATABASE_REGRESSION");
        } catch (ManagedProtocolException e) {
            Assert.assertEquals(ManagedProtocolException.Kind.DATABASE_REGRESSION, e.getKind());
        }

        // 7. Lower-index ACTIVE projection with null database_id must throw DATABASE_REGRESSION, never ignored.
        try {
            f4.observeProjection(preInitStale, ManagedDiscoveryClient.WatchProjection.active(bindingA));
            Assert.fail("lower-index ACTIVE with null database_id must throw DATABASE_REGRESSION");
        } catch (ManagedProtocolException e) {
            Assert.assertEquals(ManagedProtocolException.Kind.DATABASE_REGRESSION, e.getKind());
        }
    }

    private static ManagedBinding bindingFor(String nodeId, long epoch, long order, String origin) {
        return new ManagedBinding(
                new ManagedScope(AUTH_ID, "prod", "sha256:" + DIGEST_AA),
                DB_ID,
                new ManagedIntentRef("op-" + order, DIGEST_BB),
                epoch,
                new ManagedGrantRef("op-" + order, order, new ManagedIncarnation(nodeId, 1L)),
                order,
                origin,
                "qdb.internal"
        );
    }
}
