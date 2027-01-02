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
import io.questdb.client.cutlass.qwp.client.managed.DiscoveryServer;
import io.questdb.client.cutlass.qwp.client.managed.DiscoveryServerRole;
import io.questdb.client.cutlass.qwp.client.managed.DiscoverySnapshot;
import io.questdb.client.cutlass.qwp.client.managed.ManagedBinding;
import io.questdb.client.cutlass.qwp.client.managed.ManagedConnectFencer;
import io.questdb.client.cutlass.qwp.client.managed.ManagedCursor;
import io.questdb.client.cutlass.qwp.client.managed.ManagedDiscoveryClient;
import io.questdb.client.cutlass.qwp.client.managed.ManagedGrantRef;
import io.questdb.client.cutlass.qwp.client.managed.ManagedIncarnation;
import io.questdb.client.cutlass.qwp.client.managed.ManagedIntentRef;
import io.questdb.client.cutlass.qwp.client.managed.ManagedProtocolException;
import io.questdb.client.cutlass.qwp.client.managed.ManagedScope;
import io.questdb.client.cutlass.qwp.client.managed.PrimaryProjection;
import org.junit.Assert;
import org.junit.Test;

import java.io.IOException;
import java.util.Arrays;
import java.util.Collections;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

public class ManagedConnectFencerTest {

    private static final String AUTH_ID = "11111111-1111-4111-8111-111111111111";
    private static final String DB_ID = "44444444-4444-4444-8444-444444444444";
    private static final String DIGEST_AA = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa";
    private static final String DIGEST_BB = "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb";
    private static final String NODE_A = "22222222-2222-4222-8222-222222222222";
    private static final String NODE_B = "33333333-3333-4333-8333-333333333333";
    private static final String NODE_R1 = "55555555-5555-4555-8555-555555555555";
    private static final String NODE_R2 = "66666666-6666-4666-8666-666666666666";

    @Test
    public void testDelayedLookupAttemptIsCancelledByLaterWithdrawal() {
        ManagedBinding bindingA = bindingFor(NODE_A, 1L, 1L, "wss://qdb-a.internal:9000/write/v4");
        ManagedBinding bindingB = bindingFor(NODE_B, 2L, 2L, "wss://qdb-b.internal:9000/write/v4");
        DiscoverySnapshot[] withdrawals = {
                snapshotNoActive("superseded"),
                DiscoverySnapshot.bindingRefused("binding_unverified"),
                snapshotActive(bindingB)
        };
        for (DiscoverySnapshot withdrawal : withdrawals) {
            PrimaryProjection.Kind kind = withdrawal.primary().kind();
            for (boolean isWatch : new boolean[]{false, true}) {
                String label = kind + ", isWatch=" + isWatch;
                ManagedConnectFencer fencer = new ManagedConnectFencer();
                // The primary was withdrawn at 10 and published again at 11.
                fencer.observeProjection(cursor(10L), snapshotNoActive("superseded"));
                fencer.observeProjection(cursor(11L), snapshotActive(bindingA));
                ManagedConnectFencer.ConnectAttempt first =
                        fencer.beginConnect(lookupActive(bindingA, cursor(9L)));
                ManagedConnectFencer.ConnectAttempt second =
                        fencer.beginConnect(lookupActive(bindingA, cursor(8L)));
                AtomicInteger firstCancels = new AtomicInteger();
                AtomicInteger secondCancels = new AtomicInteger();
                first.registerCancelCallback(firstCancels::incrementAndGet);
                second.registerCancelCallback(secondCancels::incrementAndGet);

                // Neither the past nor the same binding at a newer cursor cancels them.
                Assert.assertFalse(label, fencer.observeProjection(cursor(10L), snapshotActive(bindingB)));
                Assert.assertEquals(label, cursor(11L), fencer.highWaterCursor());
                Assert.assertTrue(label, fencer.observeProjection(cursor(12L), snapshotActive(bindingA)));
                Assert.assertFalse(label, first.isCancelled());
                Assert.assertFalse(label, second.isCancelled());

                if (isWatch) {
                    Assert.assertTrue(label, fencer.observeProjection(cursor(13L), withdrawal));
                } else if (kind == PrimaryProjection.Kind.ACTIVE) {
                    Assert.assertFalse(label, fencer.beginConnect(
                            ManagedDiscoveryClient.LookupResult.ok(withdrawal, cursor(13L))).isCancelled());
                } else {
                    try {
                        fencer.beginConnect(ManagedDiscoveryClient.LookupResult.ok(withdrawal, cursor(13L)));
                        Assert.fail(label);
                    } catch (QwpManagedDiscoveryUnavailableException e) {
                        QwpManagedDiscoveryUnavailableException.Reason expectedReason =
                                kind == PrimaryProjection.Kind.BINDING_REFUSED
                                        ? QwpManagedDiscoveryUnavailableException.Reason.REFUSED
                                        : QwpManagedDiscoveryUnavailableException.Reason.NO_ACTIVE_PRIMARY;
                        Assert.assertEquals(label, expectedReason, e.getReason());
                    }
                }
                Assert.assertTrue(label, first.isCancelled());
                Assert.assertTrue(label, second.isCancelled());
                Assert.assertEquals(label, 1, firstCancels.get());
                Assert.assertEquals(label, 1, secondCancels.get());
                Assert.assertEquals(label, cursor(13L), fencer.highWaterCursor());
            }
        }
    }

    @Test
    public void testDelayedLookupDiscardedAndInFlightConnectCancelledOnWithdrawal() {
        ManagedConnectFencer fencer = new ManagedConnectFencer();
        ManagedBinding bindingA = bindingFor(NODE_A, 1L, 1L, "wss://qdb-a.internal:9000/write/v4");
        ManagedBinding bindingB = bindingFor(NODE_B, 2L, 2L, "wss://qdb-b.internal:9000/write/v4");

        // Fresh lookup at index 10 starts an in-flight connect to A.
        ManagedCursor c10 = new ManagedCursor(AUTH_ID, DB_ID, 1L, 1L, 10L);
        ManagedConnectFencer.ConnectAttempt attemptA = fencer.beginConnect(
                lookupActive(bindingA, c10)
        );
        AtomicInteger cancelCount = new AtomicInteger(0);
        attemptA.registerCancelCallback(cancelCount::incrementAndGet);
        Assert.assertFalse(attemptA.isCancelled());

        // Newer watch withdrawal arrives at index 11 -> cancels attemptA immediately!
        ManagedCursor c11 = new ManagedCursor(AUTH_ID, DB_ID, 1L, 1L, 11L);
        Assert.assertTrue(fencer.observeProjection(c11, snapshotNoActive("superseded")));
        Assert.assertTrue(attemptA.isCancelled());
        Assert.assertEquals(1, cancelCount.get());

        // Delayed older Active(A, index 10) lookup arrives AFTER withdrawal -> MUST be discarded!
        try {
            fencer.beginConnect(lookupActive(bindingA, c10));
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
                lookupActive(bindingB, c12)
        );
        Assert.assertFalse(attemptB.isCancelled());

        // Same binding at newer index 13 does NOT cancel attemptB.
        ManagedCursor c13 = new ManagedCursor(AUTH_ID, DB_ID, 1L, 1L, 13L);
        Assert.assertTrue(fencer.observeProjection(c13, snapshotActive(bindingB)));
        Assert.assertFalse(attemptB.isCancelled());

        // Different binding at newer index 14 cancels attemptB.
        ManagedCursor c14 = new ManagedCursor(AUTH_ID, DB_ID, 1L, 1L, 14L);
        Assert.assertTrue(fencer.observeProjection(c14, snapshotActive(bindingA)));
        Assert.assertTrue(attemptB.isCancelled());
    }

    @Test
    public void testDelayedLookupOfTheActiveBindingIsAuthorized() {
        ManagedBinding bindingA = bindingFor(NODE_A, 1L, 1L, "wss://qdb-a.internal:9000/write/v4");
        DiscoveryServer replica1 = new DiscoveryServer(
                NODE_R1, 1L, 1L, DiscoveryServerRole.REPLICA, "wss://qdb-r1.internal:9000", "qdb-r1.internal", "us-east-1a", true
        );
        DiscoverySnapshot activeWithReplica = new DiscoverySnapshot(
                PrimaryProjection.active(bindingFor(NODE_A, 1L, 1L, "wss://qdb-a.internal:9000/write/v4")),
                Arrays.asList(primaryServerFor(bindingA, "us-east-1a"), replica1)
        );
        Object[][] cases = {
                // the newer observation, whether the older lookup of A is still current
                {snapshotActive(bindingFor(NODE_A, 1L, 1L, "wss://qdb-a.internal:9000/write/v4")), true},
                // Same active primary with a replica topology change in servers: primary binding is unchanged.
                {activeWithReplica, true},
                {snapshotActive(bindingFor(NODE_B, 2L, 2L, "wss://qdb-b.internal:9000/write/v4")), false},
                // The same node and address after a takeover: a new grant.
                {snapshotActive(bindingFor(NODE_A, 3L, 3L, "wss://qdb-a.internal:9000/write/v4")), false},
                {snapshotNoActive("superseded"), false},
                {DiscoverySnapshot.bindingRefused("binding_unverified"), false},
        };
        ManagedCursor newer = new ManagedCursor(AUTH_ID, DB_ID, 2L, 9L, 11L);
        ManagedCursor[] olderCursors = {
                new ManagedCursor(AUTH_ID, DB_ID, 2L, 9L, 10L),
                new ManagedCursor(AUTH_ID, DB_ID, 1L, 1L, 10L)
        };
        for (Object[] row : cases) {
            DiscoverySnapshot snapshot = (DiscoverySnapshot) row[0];
            PrimaryProjection.Kind kind = snapshot.primary().kind();
            for (boolean isWatch : new boolean[]{false, true}) {
                for (ManagedCursor older : olderCursors) {
                    String label = snapshot.primary() + ", isWatch=" + isWatch + ", older=" + older;
                    ManagedConnectFencer fencer = new ManagedConnectFencer();
                    ManagedConnectFencer.ConnectAttempt inFlight = null;
                    if (isWatch) {
                        fencer.observeProjection(newer, snapshot);
                    } else if (kind == PrimaryProjection.Kind.ACTIVE) {
                        inFlight = fencer.beginConnect(ManagedDiscoveryClient.LookupResult.ok(snapshot, newer));
                    } else {
                        try {
                            fencer.beginConnect(ManagedDiscoveryClient.LookupResult.ok(snapshot, newer));
                            Assert.fail(label);
                        } catch (QwpManagedDiscoveryUnavailableException e) {
                            QwpManagedDiscoveryUnavailableException.Reason expectedReason =
                                    kind == PrimaryProjection.Kind.BINDING_REFUSED
                                            ? QwpManagedDiscoveryUnavailableException.Reason.REFUSED
                                            : QwpManagedDiscoveryUnavailableException.Reason.NO_ACTIVE_PRIMARY;
                            Assert.assertEquals(label, expectedReason, e.getReason());
                        }
                    }

                    ManagedConnectFencer.ConnectAttempt attempt = null;
                    try {
                        attempt = fencer.beginConnect(lookupActive(bindingA, older));
                        Assert.assertTrue(label, (Boolean) row[1]);
                    } catch (QwpManagedDiscoveryUnavailableException e) {
                        Assert.assertFalse(label, (Boolean) row[1]);
                        Assert.assertEquals(label,
                                QwpManagedDiscoveryUnavailableException.Reason.SUPERSEDED_BY_NEWER_OBSERVATION, e.getReason());
                        Assert.assertEquals(label, "superseded", e.getCode());
                        Assert.assertEquals(label,
                                "delayed active lookup at index 10 superseded by high-water index 11", e.getMessage());
                    }
                    if (inFlight != null) {
                        Assert.assertFalse(label, inFlight.isCancelled());
                    }
                    if (attempt != null) {
                        Assert.assertFalse(label, attempt.isCancelled());
                        Assert.assertEquals(label, bindingA, attempt.binding());
                        Assert.assertEquals(label, older, attempt.cursor());
                    }
                    Assert.assertEquals(label, newer, fencer.highWaterCursor());
                }
            }
        }
    }

    @Test
    public void testForkIsRejectedAlsoWhenItNamesTheActiveBinding() {
        ManagedBinding bindingA = bindingFor(NODE_A, 1L, 1L, "wss://qdb-a.internal:9000/write/v4");
        ManagedCursor highWater = new ManagedCursor(AUTH_ID, DB_ID, 2L, 9L, 18L);
        Object[][] cases = {
                // cursor of the lookup, expected error
                {new ManagedCursor(AUTH_ID, DB_ID, 3L, 1L, 15L), ManagedProtocolException.Kind.TERM_REGRESSION},
                {new ManagedCursor(AUTH_ID, DB_ID, 2L, 7L, 15L), ManagedProtocolException.Kind.CONFLICTING_LEADER_IN_TERM},
                {new ManagedCursor(AUTH_ID, DB_ID, 1L, 1L, 19L), ManagedProtocolException.Kind.TERM_REGRESSION},
                {new ManagedCursor(AUTH_ID, DB_ID, 2L, 7L, 18L), ManagedProtocolException.Kind.CONFLICTING_HISTORY},
                {new ManagedCursor(NODE_A, DB_ID, 1L, 1L, 15L), ManagedProtocolException.Kind.AUTHORITY_MISMATCH},
                {new ManagedCursor(AUTH_ID, NODE_A, 1L, 1L, 15L), ManagedProtocolException.Kind.DATABASE_MISMATCH},
                {new ManagedCursor(AUTH_ID, null, 1L, 1L, 15L), ManagedProtocolException.Kind.DATABASE_REGRESSION},
        };
        for (Object[] row : cases) {
            String label = String.valueOf(row[0]);
            ManagedConnectFencer fencer = new ManagedConnectFencer();
            ManagedConnectFencer.ConnectAttempt inFlight =
                    fencer.beginConnect(lookupActive(bindingA, highWater));
            try {
                fencer.beginConnect(lookupActive(bindingA, (ManagedCursor) row[0]));
                Assert.fail(label);
            } catch (ManagedProtocolException e) {
                Assert.assertEquals(label, row[1], e.getKind());
            }
            Assert.assertTrue(label, inFlight.isCancelled());
            Assert.assertEquals(label, highWater, fencer.highWaterCursor());
        }

        // An older cursor cannot have a database id that the newer one lacks.
        ManagedCursor preInit = new ManagedCursor(AUTH_ID, null, 2L, 9L, 18L);
        ManagedConnectFencer fencer = new ManagedConnectFencer();
        fencer.observeProjection(preInit, snapshotNoActive("bootstrap"));
        try {
            fencer.beginConnect(lookupActive(bindingA, new ManagedCursor(AUTH_ID, DB_ID, 2L, 9L, 15L)));
            Assert.fail("the database id cannot disappear");
        } catch (ManagedProtocolException e) {
            Assert.assertEquals(ManagedProtocolException.Kind.DATABASE_REGRESSION, e.getKind());
        }
        Assert.assertEquals(preInit, fencer.highWaterCursor());
    }

    @Test
    public void testBindingRefusedInSnapshotCancelsInFlightAndThrowsRefused() {
        ManagedConnectFencer fencer = new ManagedConnectFencer();
        ManagedBinding bindingA = bindingFor(NODE_A, 1L, 1L, "wss://qdb-a.internal:9000/write/v4");
        ManagedCursor c10 = new ManagedCursor(AUTH_ID, DB_ID, 1L, 1L, 10L);
        ManagedConnectFencer.ConnectAttempt attemptA = fencer.beginConnect(lookupActive(bindingA, c10));
        Assert.assertFalse(attemptA.isCancelled());

        ManagedCursor c11 = new ManagedCursor(AUTH_ID, DB_ID, 1L, 1L, 11L);
        DiscoverySnapshot refusedSnap = new DiscoverySnapshot(
                PrimaryProjection.bindingRefused("policy_revoked"),
                Collections.<DiscoveryServer>emptyList()
        );
        try {
            fencer.beginConnect(ManagedDiscoveryClient.LookupResult.ok(refusedSnap, c11));
            Assert.fail("BINDING_REFUSED must throw REFUSED");
        } catch (QwpManagedDiscoveryUnavailableException e) {
            Assert.assertEquals(QwpManagedDiscoveryUnavailableException.Reason.REFUSED, e.getReason());
            Assert.assertEquals("policy_revoked", e.getCode());
        }
        Assert.assertTrue("BINDING_REFUSED at newer cursor must cancel in-flight attempt", attemptA.isCancelled());
    }

    @Test
    public void testShuffleInvariantDuplicateCursorInFencerAndStateMachine() {
        ManagedBinding bindingA = bindingFor(NODE_A, 1L, 1L, "wss://qdb-a.internal:9000/write/v4");
        DiscoveryServer p = primaryServerFor(bindingA, "eu-west-1a");
        DiscoveryServer r1 = new DiscoveryServer(
                NODE_R1, 1L, 1L, DiscoveryServerRole.REPLICA,
                "wss://qdb-r1.internal:9000/read/v4", "qdb-r1.internal", "eu-west-1a", true
        );
        DiscoveryServer r2 = new DiscoveryServer(
                NODE_R2, 1L, 1L, DiscoveryServerRole.REPLICA,
                "wss://qdb-r2.internal:9000/read/v4", "qdb-r2.internal", "eu-west-1b", true
        );
        DiscoverySnapshot order1 = new DiscoverySnapshot(PrimaryProjection.active(bindingA), Arrays.asList(p, r1, r2));
        DiscoverySnapshot order2 = new DiscoverySnapshot(PrimaryProjection.active(bindingA), Arrays.asList(r2, p, r1));
        Assert.assertTrue(order1.sameCanonicalTopology(order2));
        Assert.assertNotEquals(order1, order2);

        ManagedCursor c9 = new ManagedCursor(AUTH_ID, DB_ID, 1L, 1L, 9L);
        ManagedCursor c10 = new ManagedCursor(AUTH_ID, DB_ID, 1L, 1L, 10L);

        // Fencer accepts shuffled duplicate without throwing CONFLICTING_HISTORY.
        ManagedConnectFencer fencer = new ManagedConnectFencer();
        ManagedConnectFencer.ConnectAttempt att = fencer.beginConnect(ManagedDiscoveryClient.LookupResult.ok(order1, c10));
        Assert.assertFalse(fencer.observeProjection(c10, order2));
        Assert.assertFalse(att.isCancelled());
        fencer.finishAttempt(att);

        // Watch state machine accepts shuffled duplicate as IGNORED_DUPLICATE.
        ManagedScope scope = new ManagedScope(AUTH_ID, "prod", "sha256:" + DIGEST_AA);
        CoordinatorWatchStateMachine sm = new CoordinatorWatchStateMachine(scope, DB_ID, 30_000L);
        sm.onSnapshot(c10, order1, 1_000L);
        Assert.assertEquals(
                CoordinatorWatchStateMachine.EventAction.IGNORED_DUPLICATE,
                sm.onEvent("stream-1", c9, c10, order2, 2_000L)
        );
    }

    @Test
    public void testUnpinnedWatchStateMachinePinsScopeAndRejectsPreBindServers() {
        // Unpinned state machine (all null) pins authority_id, cluster, storage_namespace on first snapshot.
        CoordinatorWatchStateMachine sm = new CoordinatorWatchStateMachine(null, null, null, null, 30_000L);
        ManagedBinding bindingA = bindingFor(NODE_A, 1L, 1L, "wss://qdb-a.internal:9000/write/v4");
        ManagedCursor c10 = new ManagedCursor(AUTH_ID, DB_ID, 1L, 1L, 10L);
        sm.onSnapshot(c10, snapshotActive(bindingA), 1_000L);
        Assert.assertEquals(AUTH_ID, sm.pinnedAuthorityId());
        Assert.assertEquals("prod", sm.pinnedCluster());
        Assert.assertEquals("sha256:" + DIGEST_AA, sm.pinnedStorageNamespace());

        // Subsequent snapshot from a different authority must fail with AUTHORITY_MISMATCH.
        ManagedCursor wrongAuth = new ManagedCursor("99999999-9999-4999-8999-999999999999", DB_ID, 1L, 1L, 11L);
        try {
            sm.onSnapshot(wrongAuth, snapshotNoActive("other"), 2_000L);
            Assert.fail("different authority after pinning must throw AUTHORITY_MISMATCH");
        } catch (ManagedProtocolException e) {
            Assert.assertEquals(ManagedProtocolException.Kind.AUTHORITY_MISMATCH, e.getKind());
        }

        // Pre-bind (database_id == null) cursor with non-empty servers list must be rejected.
        CoordinatorWatchStateMachine preBind = new CoordinatorWatchStateMachine(
                AUTH_ID, "prod", "sha256:" + DIGEST_AA, null, 30_000L
        );
        ManagedCursor cNull = new ManagedCursor(AUTH_ID, null, 1L, 1L, 5L);
        DiscoveryServer strayReplica = new DiscoveryServer(
                NODE_R1, 1L, 1L, DiscoveryServerRole.REPLICA,
                "wss://qdb-r1.internal:9000/read/v4", "qdb-r1.internal", "eu-west-1a", true
        );
        DiscoverySnapshot badPreBind = new DiscoverySnapshot(
                PrimaryProjection.noActive("bootstrap"),
                Collections.singletonList(strayReplica)
        );
        try {
            preBind.onSnapshot(cNull, badPreBind, 1_000L);
            Assert.fail("pre-bind snapshot with non-empty servers must throw");
        } catch (ManagedProtocolException e) {
            Assert.assertEquals(ManagedProtocolException.Kind.DATABASE_MISMATCH, e.getKind());
        }
    }

    @Test
    public void testNewerLookupCancelsConnectToSupersededPrimary() {
        ManagedBinding bindingA = bindingFor(NODE_A, 1L, 1L, "wss://qdb-a.internal:9000/write/v4");
        ManagedBinding bindingB = bindingFor(NODE_B, 2L, 2L, "wss://qdb-b.internal:9000/write/v4");
        ManagedConnectFencer fencer = new ManagedConnectFencer();
        AtomicInteger cancelCount = new AtomicInteger();
        ManagedConnectFencer.ConnectAttempt attemptA = fencer.beginConnect(lookupActive(
                bindingA, new ManagedCursor(AUTH_ID, DB_ID, 1L, 1L, 10L)));
        attemptA.registerCancelCallback(cancelCount::incrementAndGet);

        // The lookup of another connect, of a background drainer for example, still names A.
        ManagedConnectFencer.ConnectAttempt sameA = fencer.beginConnect(lookupActive(
                bindingA, new ManagedCursor(AUTH_ID, DB_ID, 1L, 1L, 11L)));
        Assert.assertFalse(attemptA.isCancelled());

        ManagedConnectFencer.ConnectAttempt attemptB = fencer.beginConnect(lookupActive(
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
                lookupActive(bindingA, highWater)
        );
        fencer.finishAttempt(attempt);

        // Higher index with LOWER term is Raft history corruption (TERM_REGRESSION), not a delayed older observation.
        ManagedCursor corrupted = new ManagedCursor(AUTH_ID, DB_ID, 4L, 1L, 11L);
        try {
            fencer.beginConnect(lookupActive(bindingB, corrupted));
            Assert.fail("beginConnect(ACTIVE) must propagate TERM_REGRESSION");
        } catch (ManagedProtocolException e) {
            Assert.assertEquals(ManagedProtocolException.Kind.TERM_REGRESSION, e.getKind());
        }
        try {
            fencer.beginConnect(lookupNoActive("draining", corrupted));
            Assert.fail("beginConnect(NO_ACTIVE) must propagate TERM_REGRESSION");
        } catch (ManagedProtocolException e) {
            Assert.assertEquals(ManagedProtocolException.Kind.TERM_REGRESSION, e.getKind());
        }
        try {
            fencer.observeProjection(corrupted, snapshotActive(bindingB));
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

        Assert.assertEquals("none", PrimaryProjection.noActive(null).reason());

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
                lookupActive(bindingA, c10)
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
        sm.onSnapshot(c10, snapshotActive(bindingA), t0);
        Assert.assertFalse(sm.isViewStale());

        // Exact duplicate ignored (valid event whose previous_cursor < cursor and identical payload)
        Assert.assertEquals(
                CoordinatorWatchStateMachine.EventAction.IGNORED_DUPLICATE,
                sm.onEvent("stream-1", c9, c10, snapshotActive(bindingA), t0 + 1_000L)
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
                sm.onEvent("stream-1", c10, c15, snapshotActive(bindingB), t1)
        );
        Assert.assertFalse(sm.isViewStale());
        Assert.assertEquals(c15, sm.currentCursor());

        // Server restart (stream_id changes) -> RESNAPSHOT_REQUIRED and view discarded!
        ManagedCursor c20 = new ManagedCursor(AUTH_ID, DB_ID, 1L, 1L, 20L);
        Assert.assertEquals(
                CoordinatorWatchStateMachine.EventAction.RESNAPSHOT_REQUIRED,
                sm.onEvent("stream-2", c15, c20, snapshotNoActive("superseded"), t1 + 1_000L)
        );
        Assert.assertTrue(sm.isResnapshotRequired());
        Assert.assertNull(sm.currentSnapshot());

        // Resnapshot at c20 restores fresh view; broken previous_cursor triggers resnapshot
        sm.onSnapshot(c20, snapshotNoActive("superseded"), t1 + 2_000L);
        Assert.assertFalse(sm.isResnapshotRequired());
        ManagedCursor c22 = new ManagedCursor(AUTH_ID, DB_ID, 1L, 1L, 22L);
        Assert.assertEquals(
                CoordinatorWatchStateMachine.EventAction.RESNAPSHOT_REQUIRED,
                sm.onEvent("stream-2", c15, c22, snapshotActive(bindingB), t1 + 3_000L)
        );
        Assert.assertTrue(sm.isResnapshotRequired());
    }

    @Test
    public void testWatchStateMachinePreservesStalenessOnDiscardWithoutSpuriousStale() {
        ManagedScope scope = new ManagedScope(AUTH_ID, "prod", "sha256:" + DIGEST_AA);
        ManagedBinding bindingA = bindingFor(NODE_A, 1L, 1L, "wss://qdb-a.internal:9000/write/v4");
        ManagedBinding bindingB = bindingFor(NODE_B, 2L, 2L, "wss://qdb-b.internal:9000/write/v4");
        long t0 = 1_000_000_000L;
        long tThreshold = t0 + TimeUnit.MILLISECONDS.toNanos(30_000L);
        long tBefore = t0 + TimeUnit.MILLISECONDS.toNanos(29_999L);
        ManagedCursor c8 = new ManagedCursor(AUTH_ID, DB_ID, 1L, 1L, 8L);
        ManagedCursor c9 = new ManagedCursor(AUTH_ID, DB_ID, 1L, 1L, 9L);
        ManagedCursor c10 = new ManagedCursor(AUTH_ID, DB_ID, 1L, 1L, 10L);
        ManagedCursor c11 = new ManagedCursor(AUTH_ID, DB_ID, 1L, 1L, 11L);
        ManagedCursor c12 = new ManagedCursor(AUTH_ID, DB_ID, 1L, 1L, 12L);

        // 1. Broken previous_cursor at threshold discards view AND preserves a single pending stale transition.
        CoordinatorWatchStateMachine smBroken = new CoordinatorWatchStateMachine(scope, DB_ID, 30_000L);
        smBroken.onSnapshot(c10, snapshotActive(bindingA), t0);
        Assert.assertEquals(
                CoordinatorWatchStateMachine.EventAction.RESNAPSHOT_REQUIRED,
                smBroken.onEvent("stream-1", c8, c12, snapshotActive(bindingB), tThreshold)
        );
        Assert.assertTrue(smBroken.isResnapshotRequired());
        Assert.assertTrue(smBroken.isViewStale());
        Assert.assertTrue("checkSilence must report stale transition after threshold discard",
                smBroken.checkSilence(tThreshold));
        Assert.assertEquals(30_000L, smBroken.silenceMillis(tThreshold));
        Assert.assertFalse("pending stale transition must be consumed once",
                smBroken.checkSilence(tThreshold + TimeUnit.SECONDS.toNanos(5L)));

        // 2. stream_id change at threshold (duplicate and advancing) preserves pending stale transition.
        CoordinatorWatchStateMachine smStreamDup = new CoordinatorWatchStateMachine(scope, DB_ID, 30_000L);
        smStreamDup.onSnapshot(c10, snapshotActive(bindingA), t0);
        Assert.assertEquals(
                CoordinatorWatchStateMachine.EventAction.DELIVERED,
                smStreamDup.onEvent("stream-1", c10, c11, snapshotActive(bindingA), t0)
        );
        Assert.assertEquals(
                CoordinatorWatchStateMachine.EventAction.RESNAPSHOT_REQUIRED,
                smStreamDup.onEvent("stream-2", c10, c11, snapshotActive(bindingA), tThreshold)
        );
        Assert.assertTrue(smStreamDup.checkSilence(tThreshold));
        Assert.assertFalse(smStreamDup.checkSilence(tThreshold + 1L));

        CoordinatorWatchStateMachine smStreamAdv = new CoordinatorWatchStateMachine(scope, DB_ID, 30_000L);
        smStreamAdv.onSnapshot(c10, snapshotActive(bindingA), t0);
        Assert.assertEquals(
                CoordinatorWatchStateMachine.EventAction.DELIVERED,
                smStreamAdv.onEvent("stream-1", c10, c11, snapshotActive(bindingA), t0)
        );
        Assert.assertEquals(
                CoordinatorWatchStateMachine.EventAction.RESNAPSHOT_REQUIRED,
                smStreamAdv.onEvent("stream-2", c11, c12, snapshotActive(bindingB), tThreshold)
        );
        Assert.assertTrue(smStreamAdv.checkSilence(tThreshold));
        Assert.assertFalse(smStreamAdv.checkSilence(tThreshold + 1L));

        // 3. database_id transition at threshold (both previousCursor!=cursor and currentCursor!=cursor)
        //    preserves pending stale transition.
        CoordinatorWatchStateMachine smDbPrev = new CoordinatorWatchStateMachine(scope, null, 30_000L);
        ManagedCursor cNull10 = new ManagedCursor(AUTH_ID, null, 1L, 1L, 10L);
        smDbPrev.onSnapshot(cNull10, snapshotNoActive("bootstrap"), t0);
        Assert.assertEquals(
                CoordinatorWatchStateMachine.EventAction.RESNAPSHOT_REQUIRED,
                smDbPrev.onEvent("stream-1", cNull10, c11, snapshotActive(bindingA), tThreshold)
        );
        Assert.assertTrue(smDbPrev.checkSilence(tThreshold));
        Assert.assertFalse(smDbPrev.checkSilence(tThreshold + 1L));

        CoordinatorWatchStateMachine smDbCurr = new CoordinatorWatchStateMachine(scope, null, 30_000L);
        smDbCurr.onSnapshot(cNull10, snapshotNoActive("bootstrap"), t0);
        Assert.assertEquals(
                CoordinatorWatchStateMachine.EventAction.RESNAPSHOT_REQUIRED,
                smDbCurr.onEvent("stream-1", c11, c12, snapshotActive(bindingA), tThreshold)
        );
        Assert.assertTrue(smDbCurr.checkSilence(tThreshold));
        Assert.assertFalse(smDbCurr.checkSilence(tThreshold + 1L));

        // 4. ManagedProtocolException paths in onEvent at threshold preserve pending stale transition:
        //    previous_cursor > cursor, previous_cursor == cursor, regressed cursor, and conflicting duplicate.
        CoordinatorWatchStateMachine smPrevRegress = new CoordinatorWatchStateMachine(scope, DB_ID, 30_000L);
        smPrevRegress.onSnapshot(c10, snapshotActive(bindingA), t0);
        try {
            smPrevRegress.onEvent("stream-1", c11, c10, snapshotActive(bindingA), tThreshold);
            Assert.fail("expected INDEX_REGRESSION");
        } catch (ManagedProtocolException e) {
            Assert.assertEquals(ManagedProtocolException.Kind.INDEX_REGRESSION, e.getKind());
        }
        Assert.assertTrue(smPrevRegress.checkSilence(tThreshold));
        Assert.assertFalse(smPrevRegress.checkSilence(tThreshold + 1L));

        CoordinatorWatchStateMachine smNonAdv = new CoordinatorWatchStateMachine(scope, DB_ID, 30_000L);
        smNonAdv.onSnapshot(c10, snapshotActive(bindingA), t0);
        try {
            smNonAdv.onEvent("stream-1", c10, c10, snapshotActive(bindingA), tThreshold);
            Assert.fail("expected CONFLICTING_HISTORY");
        } catch (ManagedProtocolException e) {
            Assert.assertEquals(ManagedProtocolException.Kind.CONFLICTING_HISTORY, e.getKind());
        }
        Assert.assertTrue(smNonAdv.checkSilence(tThreshold));
        Assert.assertFalse(smNonAdv.checkSilence(tThreshold + 1L));

        CoordinatorWatchStateMachine smRegress = new CoordinatorWatchStateMachine(scope, DB_ID, 30_000L);
        smRegress.onSnapshot(c11, snapshotActive(bindingA), t0);
        try {
            smRegress.onEvent("stream-1", c9, c10, snapshotActive(bindingA), tThreshold);
            Assert.fail("expected INDEX_REGRESSION");
        } catch (ManagedProtocolException e) {
            Assert.assertEquals(ManagedProtocolException.Kind.INDEX_REGRESSION, e.getKind());
        }
        Assert.assertTrue(smRegress.checkSilence(tThreshold));
        Assert.assertFalse(smRegress.checkSilence(tThreshold + 1L));

        CoordinatorWatchStateMachine smConfDupEvt = new CoordinatorWatchStateMachine(scope, DB_ID, 30_000L);
        smConfDupEvt.onSnapshot(c10, snapshotActive(bindingA), t0);
        try {
            smConfDupEvt.onEvent("stream-1", c9, c10, snapshotActive(bindingB), tThreshold);
            Assert.fail("expected CONFLICTING_HISTORY");
        } catch (ManagedProtocolException e) {
            Assert.assertEquals(ManagedProtocolException.Kind.CONFLICTING_HISTORY, e.getKind());
        }
        Assert.assertTrue(smConfDupEvt.checkSilence(tThreshold));
        Assert.assertFalse(smConfDupEvt.checkSilence(tThreshold + 1L));

        // 5. Conflicting duplicate onSnapshot at threshold preserves pending stale transition.
        CoordinatorWatchStateMachine smConfSnap = new CoordinatorWatchStateMachine(scope, DB_ID, 30_000L);
        smConfSnap.onSnapshot(c10, snapshotActive(bindingA), t0);
        try {
            smConfSnap.onSnapshot(c10, snapshotActive(bindingB), tThreshold);
            Assert.fail("expected CONFLICTING_HISTORY");
        } catch (ManagedProtocolException e) {
            Assert.assertEquals(ManagedProtocolException.Kind.CONFLICTING_HISTORY, e.getKind());
        }
        Assert.assertTrue(smConfSnap.isResnapshotRequired());
        Assert.assertTrue("checkSilence must report stale transition after conflicting snapshot at threshold",
                smConfSnap.checkSilence(tThreshold));
        Assert.assertFalse(smConfSnap.checkSilence(tThreshold + 1L));

        // 6. Valid DELIVERED event and valid onSnapshot arriving right AT threshold never fire spurious stale.
        CoordinatorWatchStateMachine smValidEvt = new CoordinatorWatchStateMachine(scope, DB_ID, 30_000L);
        smValidEvt.onSnapshot(c10, snapshotActive(bindingA), t0);
        Assert.assertEquals(
                CoordinatorWatchStateMachine.EventAction.DELIVERED,
                smValidEvt.onEvent("stream-1", c10, c11, snapshotActive(bindingB), tThreshold)
        );
        Assert.assertFalse(smValidEvt.isViewStale());
        Assert.assertFalse(smValidEvt.checkSilence(tThreshold));

        CoordinatorWatchStateMachine smValidSnap = new CoordinatorWatchStateMachine(scope, DB_ID, 30_000L);
        smValidSnap.onSnapshot(c10, snapshotActive(bindingA), t0);
        smValidSnap.onSnapshot(c11, snapshotActive(bindingB), tThreshold);
        Assert.assertFalse(smValidSnap.isViewStale());
        Assert.assertFalse(smValidSnap.checkSilence(tThreshold));

        // 7. Discard BEFORE threshold must not report stale then or later.
        CoordinatorWatchStateMachine smBefore = new CoordinatorWatchStateMachine(scope, DB_ID, 30_000L);
        smBefore.onSnapshot(c10, snapshotActive(bindingA), t0);
        Assert.assertEquals(
                CoordinatorWatchStateMachine.EventAction.RESNAPSHOT_REQUIRED,
                smBefore.onEvent("stream-1", c8, c12, snapshotActive(bindingB), tBefore)
        );
        Assert.assertFalse(smBefore.checkSilence(tBefore));
        Assert.assertFalse(smBefore.checkSilence(tThreshold + TimeUnit.SECONDS.toNanos(10L)));

        // 8. Event arriving before any baseline snapshot (currentCursor == null) must never set pending stale.
        CoordinatorWatchStateMachine smNoBaseline = new CoordinatorWatchStateMachine(scope, DB_ID, 30_000L);
        Assert.assertEquals(
                CoordinatorWatchStateMachine.EventAction.RESNAPSHOT_REQUIRED,
                smNoBaseline.onEvent("stream-1", c9, c10, snapshotActive(bindingA), tThreshold)
        );
        Assert.assertFalse("unattached state machine must not report stale after discard",
                smNoBaseline.checkSilence(tThreshold));

        // 9. Already-emitted stale must NOT emit a duplicate stale transition on subsequent discard.
        CoordinatorWatchStateMachine smAlreadyStale = new CoordinatorWatchStateMachine(scope, DB_ID, 30_000L);
        smAlreadyStale.onSnapshot(c10, snapshotActive(bindingA), t0);
        Assert.assertTrue(smAlreadyStale.checkSilence(tThreshold));
        Assert.assertEquals(
                CoordinatorWatchStateMachine.EventAction.RESNAPSHOT_REQUIRED,
                smAlreadyStale.onEvent("stream-1", c8, c12, snapshotActive(bindingB), tThreshold + 1_000L)
        );
        Assert.assertFalse("already-emitted stale must not re-fire after discard",
                smAlreadyStale.checkSilence(tThreshold + 1_000L));

        // 10. Pending stale is cleared when a fresh onSnapshot or prepareResume installs a new baseline.
        CoordinatorWatchStateMachine smClearedSnap = new CoordinatorWatchStateMachine(scope, DB_ID, 30_000L);
        smClearedSnap.onSnapshot(c10, snapshotActive(bindingA), t0);
        Assert.assertEquals(
                CoordinatorWatchStateMachine.EventAction.RESNAPSHOT_REQUIRED,
                smClearedSnap.onEvent("stream-1", c8, c12, snapshotActive(bindingB), tThreshold)
        );
        smClearedSnap.onSnapshot(c11, snapshotActive(bindingB), tThreshold + 1_000L);
        Assert.assertFalse("fresh snapshot must clear unconsumed pending stale",
                smClearedSnap.checkSilence(tThreshold + 1_000L));

        CoordinatorWatchStateMachine smClearedResume = new CoordinatorWatchStateMachine(scope, DB_ID, 30_000L);
        smClearedResume.onSnapshot(c10, snapshotActive(bindingA), t0);
        Assert.assertEquals(
                CoordinatorWatchStateMachine.EventAction.RESNAPSHOT_REQUIRED,
                smClearedResume.onEvent("stream-1", c8, c12, snapshotActive(bindingB), tThreshold)
        );
        smClearedResume.prepareResume(c10, tThreshold + 1_000L);
        Assert.assertFalse("prepareResume must clear unconsumed pending stale",
                smClearedResume.checkSilence(tThreshold + 1_000L));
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
        sm1.onSnapshot(c10, snapshotActive(bindingA), t0);
        try {
            sm1.onEvent("stream-1", c10, c10, snapshotActive(bindingA), t0 + 1L);
            Assert.fail("event with previous_cursor == cursor must throw CONFLICTING_HISTORY");
        } catch (ManagedProtocolException e) {
            Assert.assertEquals(ManagedProtocolException.Kind.CONFLICTING_HISTORY, e.getKind());
        }
        Assert.assertTrue(sm1.isResnapshotRequired());
        Assert.assertNull(sm1.currentSnapshot());

        // 2. previous_cursor > cursor inside an event frame throws INDEX_REGRESSION and discards view.
        CoordinatorWatchStateMachine sm2 = new CoordinatorWatchStateMachine(scope, DB_ID, 30_000L);
        sm2.onSnapshot(c10, snapshotActive(bindingA), t0);
        try {
            sm2.onEvent("stream-1", c11, c10, snapshotActive(bindingA), t0 + 1L);
            Assert.fail("event with previous_cursor > cursor must throw INDEX_REGRESSION");
        } catch (ManagedProtocolException e) {
            Assert.assertEquals(ManagedProtocolException.Kind.INDEX_REGRESSION, e.getKind());
        }
        Assert.assertTrue(sm2.isResnapshotRequired());
        Assert.assertNull(sm2.currentSnapshot());

        // 3. Duplicate cursor with conflicting projection payload throws CONFLICTING_HISTORY.
        CoordinatorWatchStateMachine sm3 = new CoordinatorWatchStateMachine(scope, DB_ID, 30_000L);
        sm3.onSnapshot(c10, snapshotActive(bindingA), t0);
        try {
            sm3.onEvent("stream-1", c9, c10, snapshotActive(bindingB), t0 + 1L);
            Assert.fail("duplicate cursor with conflicting projection must throw CONFLICTING_HISTORY");
        } catch (ManagedProtocolException e) {
            Assert.assertEquals(ManagedProtocolException.Kind.CONFLICTING_HISTORY, e.getKind());
        }
        Assert.assertTrue(sm3.isResnapshotRequired());
        Assert.assertNull(sm3.currentSnapshot());

        // 4. Event whose previous_cursor has null database_id and cursor has bound database_id forces resnapshot.
        CoordinatorWatchStateMachine sm4 = new CoordinatorWatchStateMachine(scope, null, 30_000L);
        ManagedCursor cNull10 = new ManagedCursor(AUTH_ID, null, 1L, 1L, 10L);
        sm4.onSnapshot(cNull10, snapshotNoActive("bootstrap"), t0);
        Assert.assertEquals(
                CoordinatorWatchStateMachine.EventAction.RESNAPSHOT_REQUIRED,
                sm4.onEvent("stream-1", cNull10, c11, snapshotActive(bindingA), t0 + 1L)
        );
        Assert.assertTrue(sm4.isResnapshotRequired());
        Assert.assertNull(sm4.currentSnapshot());

        // 5. Event with strictly advancing (previous_cursor, cursor) that regresses against currentCursor
        //    must throw INDEX_REGRESSION and discard the view.
        CoordinatorWatchStateMachine sm5 = new CoordinatorWatchStateMachine(scope, DB_ID, 30_000L);
        sm5.onSnapshot(c11, snapshotActive(bindingA), t0);
        try {
            sm5.onEvent("stream-1", c9, c10, snapshotActive(bindingA), t0 + 1L);
            Assert.fail("event regressing against currentCursor must throw INDEX_REGRESSION");
        } catch (ManagedProtocolException e) {
            Assert.assertEquals(ManagedProtocolException.Kind.INDEX_REGRESSION, e.getKind());
        }
        Assert.assertTrue(sm5.isResnapshotRequired());
        Assert.assertNull(sm5.currentSnapshot());

        // 6. Duplicate cursor whose previous_cursor carries a different database_id (null vs bound)
        //    must return RESNAPSHOT_REQUIRED and discard view.
        CoordinatorWatchStateMachine sm6 = new CoordinatorWatchStateMachine(scope, null, 30_000L);
        ManagedCursor cNull9 = new ManagedCursor(AUTH_ID, null, 1L, 1L, 9L);
        sm6.onSnapshot(c10, snapshotActive(bindingA), t0);
        Assert.assertEquals(
                CoordinatorWatchStateMachine.EventAction.RESNAPSHOT_REQUIRED,
                sm6.onEvent("stream-1", cNull9, c10, snapshotActive(bindingA), t0 + 1L)
        );
        Assert.assertTrue(sm6.isResnapshotRequired());
        Assert.assertNull(sm6.currentSnapshot());
    }

    @Test
    public void testLowerIndexRaftForksPreInitNoActiveAndConflictingDuplicateProjections() {
        ManagedBinding bindingA = bindingFor(NODE_A, 1L, 1L, "wss://qdb-a.internal:9000/write/v4");
        ManagedBinding bindingB = bindingFor(NODE_B, 2L, 2L, "wss://qdb-b.internal:9000/write/v4");

        // 1. Lower-index Raft fork with higher term: highWater=(term=2, leader=9, index=18) vs (term=3, leader=1, index=15).
        ManagedConnectFencer f1 = new ManagedConnectFencer();
        ManagedCursor hw = new ManagedCursor(AUTH_ID, DB_ID, 2L, 9L, 18L);
        ManagedConnectFencer.ConnectAttempt activeA = f1.beginConnect(lookupActive(bindingA, hw));
        ManagedCursor forkHigherTerm = new ManagedCursor(AUTH_ID, DB_ID, 3L, 1L, 15L);
        try {
            f1.beginConnect(lookupActive(bindingB, forkHigherTerm));
            Assert.fail("lower-index higher-term fork must throw TERM_REGRESSION in beginConnect(ACTIVE)");
        } catch (ManagedProtocolException e) {
            Assert.assertEquals(ManagedProtocolException.Kind.TERM_REGRESSION, e.getKind());
        }
        Assert.assertTrue("fork detection must cancel active connect attempt", activeA.isCancelled());

        try {
            f1.beginConnect(lookupNoActive("draining", forkHigherTerm));
            Assert.fail("lower-index higher-term fork must throw TERM_REGRESSION in beginConnect(NO_ACTIVE)");
        } catch (ManagedProtocolException e) {
            Assert.assertEquals(ManagedProtocolException.Kind.TERM_REGRESSION, e.getKind());
        }
        try {
            f1.observeProjection(forkHigherTerm, snapshotActive(bindingB));
            Assert.fail("observeProjection must throw TERM_REGRESSION");
        } catch (ManagedProtocolException e) {
            Assert.assertEquals(ManagedProtocolException.Kind.TERM_REGRESSION, e.getKind());
        }

        // 2. Lower-index Raft fork with conflicting leader_id in the SAME term: (term=2, leader=7, index=15).
        ManagedCursor forkLeader = new ManagedCursor(AUTH_ID, DB_ID, 2L, 7L, 15L);
        try {
            f1.beginConnect(lookupActive(bindingB, forkLeader));
            Assert.fail("lower-index same-term leader conflict must throw CONFLICTING_LEADER_IN_TERM");
        } catch (ManagedProtocolException e) {
            Assert.assertEquals(ManagedProtocolException.Kind.CONFLICTING_LEADER_IN_TERM, e.getKind());
        }
        try {
            f1.observeProjection(forkLeader, snapshotNoActive("draining"));
            Assert.fail("observeProjection must detect same-term leader conflict at lower index");
        } catch (ManagedProtocolException e) {
            Assert.assertEquals(ManagedProtocolException.Kind.CONFLICTING_LEADER_IN_TERM, e.getKind());
        }

        // 3. Delayed pre-init NO_ACTIVE (databaseId=null, index=10) after post-init highWater (databaseId=DB_ID, index=18)
        //    is a valid historical prefix (NOT DATABASE_REGRESSION).
        ManagedCursor preInitStale = new ManagedCursor(AUTH_ID, null, 1L, 1L, 10L);
        Assert.assertFalse(
                "stale pre-init NO_ACTIVE must be ignored by observeProjection",
                f1.observeProjection(preInitStale, snapshotNoActive("bootstrap"))
        );
        try {
            f1.beginConnect(lookupNoActive("bootstrap", preInitStale));
            Assert.fail("NO_ACTIVE lookup must throw NO_ACTIVE_PRIMARY");
        } catch (QwpManagedDiscoveryUnavailableException e) {
            Assert.assertEquals(QwpManagedDiscoveryUnavailableException.Reason.NO_ACTIVE_PRIMARY, e.getReason());
        }

        // 4. Conflicting duplicate-cursor projections at highWater must throw CONFLICTING_HISTORY
        //    and NEVER authorize a dial on a cursor already observed as NO_ACTIVE or another binding.
        ManagedConnectFencer f2 = new ManagedConnectFencer();
        ManagedCursor c10 = new ManagedCursor(AUTH_ID, DB_ID, 1L, 1L, 10L);
        Assert.assertTrue(f2.observeProjection(c10, snapshotNoActive("superseded")));
        try {
            f2.beginConnect(lookupActive(bindingA, c10));
            Assert.fail("ACTIVE lookup conflicting with NO_ACTIVE at duplicate cursor must throw CONFLICTING_HISTORY");
        } catch (ManagedProtocolException e) {
            Assert.assertEquals(ManagedProtocolException.Kind.CONFLICTING_HISTORY, e.getKind());
        }

        // Duplicate-cursor conflict in beginConnect(NO_ACTIVE) cancels active attempt and throws CONFLICTING_HISTORY.
        ManagedConnectFencer f2b = new ManagedConnectFencer();
        ManagedConnectFencer.ConnectAttempt att2b = f2b.beginConnect(lookupActive(bindingA, c10));
        try {
            f2b.beginConnect(lookupNoActive("superseded", c10));
            Assert.fail("NO_ACTIVE lookup conflicting with ACTIVE at duplicate cursor must throw CONFLICTING_HISTORY");
        } catch (ManagedProtocolException e) {
            Assert.assertEquals(ManagedProtocolException.Kind.CONFLICTING_HISTORY, e.getKind());
        }
        Assert.assertTrue("conflicting duplicate-cursor NO_ACTIVE must cancel in-flight attempt", att2b.isCancelled());

        ManagedConnectFencer f3 = new ManagedConnectFencer();
        ManagedConnectFencer.ConnectAttempt att3 = f3.beginConnect(lookupActive(bindingA, c10));
        try {
            f3.observeProjection(c10, snapshotNoActive("superseded"));
            Assert.fail("conflicting duplicate-cursor watch projection must throw CONFLICTING_HISTORY");
        } catch (ManagedProtocolException e) {
            Assert.assertEquals(ManagedProtocolException.Kind.CONFLICTING_HISTORY, e.getKind());
        }
        Assert.assertTrue("conflicting duplicate-cursor projection must cancel in-flight attempt", att3.isCancelled());

        // 5. Equal-index and higher-index Raft forks/conflicts MUST cancel all in-flight connect attempts.
        ManagedConnectFencer f4 = new ManagedConnectFencer();
        ManagedCursor c18 = new ManagedCursor(AUTH_ID, DB_ID, 2L, 9L, 18L);
        ManagedConnectFencer.ConnectAttempt att4a = f4.beginConnect(lookupActive(bindingA, c18));
        ManagedCursor higherTermRegress = new ManagedCursor(AUTH_ID, DB_ID, 1L, 1L, 20L);
        try {
            f4.observeProjection(higherTermRegress, snapshotActive(bindingB));
            Assert.fail("higher-index TERM_REGRESSION must throw");
        } catch (ManagedProtocolException e) {
            Assert.assertEquals(ManagedProtocolException.Kind.TERM_REGRESSION, e.getKind());
        }
        Assert.assertTrue("observeProjection direct TERM_REGRESSION must cancel in-flight attempt", att4a.isCancelled());

        ManagedConnectFencer.ConnectAttempt att4b = f4.beginConnect(lookupActive(bindingA, c18));
        ManagedCursor equalIdxConflict = new ManagedCursor(AUTH_ID, DB_ID, 2L, 7L, 18L);
        try {
            f4.beginConnect(lookupActive(bindingB, equalIdxConflict));
            Assert.fail("equal-index conflicting leader must throw CONFLICTING_HISTORY");
        } catch (ManagedProtocolException e) {
            Assert.assertEquals(ManagedProtocolException.Kind.CONFLICTING_HISTORY, e.getKind());
        }
        Assert.assertTrue("beginConnect(ACTIVE) direct conflict must cancel in-flight attempt", att4b.isCancelled());

        ManagedConnectFencer.ConnectAttempt att4c = f4.beginConnect(lookupActive(bindingA, c18));
        try {
            f4.beginConnect(lookupNoActive("draining", higherTermRegress));
            Assert.fail("beginConnect(NO_ACTIVE) direct TERM_REGRESSION must throw");
        } catch (ManagedProtocolException e) {
            Assert.assertEquals(ManagedProtocolException.Kind.TERM_REGRESSION, e.getKind());
        }
        Assert.assertTrue("beginConnect(NO_ACTIVE) direct TERM_REGRESSION must cancel in-flight attempt", att4c.isCancelled());

        // 6. Forward DATABASE_REGRESSION (databaseId -> null at index > highWater.index) must preserve
        //    Kind.DATABASE_REGRESSION (not inverted INDEX_REGRESSION) and cancel in-flight attempts.
        ManagedConnectFencer.ConnectAttempt att4d = f4.beginConnect(lookupActive(bindingA, c18));
        ManagedCursor forwardDbRegress = new ManagedCursor(AUTH_ID, null, 2L, 9L, 20L);
        try {
            f4.observeProjection(forwardDbRegress, snapshotNoActive("bootstrap"));
            Assert.fail("forward null database_id regression must throw DATABASE_REGRESSION");
        } catch (ManagedProtocolException e) {
            Assert.assertEquals(ManagedProtocolException.Kind.DATABASE_REGRESSION, e.getKind());
        }
        Assert.assertTrue("forward DATABASE_REGRESSION must cancel in-flight attempt", att4d.isCancelled());

        try {
            f4.beginConnect(lookupNoActive("bootstrap", forwardDbRegress));
            Assert.fail("beginConnect(NO_ACTIVE) forward null database_id regression must throw DATABASE_REGRESSION");
        } catch (ManagedProtocolException e) {
            Assert.assertEquals(ManagedProtocolException.Kind.DATABASE_REGRESSION, e.getKind());
        }

        // 7. Lower-index ACTIVE projection with null database_id must throw DATABASE_REGRESSION, never ignored.
        try {
            f4.observeProjection(preInitStale, snapshotActive(bindingA));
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

    private static ManagedCursor cursor(long index) {
        return new ManagedCursor(AUTH_ID, DB_ID, 1L, 1L, index);
    }

    private static ManagedDiscoveryClient.LookupResult lookupActive(ManagedBinding binding, ManagedCursor cursor) {
        return ManagedDiscoveryClient.LookupResult.ok(snapshotActive(binding), cursor);
    }

    private static ManagedDiscoveryClient.LookupResult lookupNoActive(String reason, ManagedCursor cursor) {
        return ManagedDiscoveryClient.LookupResult.ok(snapshotNoActive(reason), cursor);
    }

    private static DiscoveryServer primaryServerFor(ManagedBinding binding, String zone) {
        return new DiscoveryServer(
                binding.grant().owner().nodeId(),
                binding.grant().owner().generation(),
                binding.endpointRevision(),
                DiscoveryServerRole.PRIMARY,
                binding.qwpOrigin(),
                binding.tlsIdentity(),
                zone,
                true
        );
    }

    private static DiscoverySnapshot snapshotActive(ManagedBinding binding) {
        return new DiscoverySnapshot(
                PrimaryProjection.active(binding),
                Collections.singletonList(primaryServerFor(binding, null))
        );
    }

    private static DiscoverySnapshot snapshotNoActive(String reason) {
        return new DiscoverySnapshot(
                PrimaryProjection.noActive(reason),
                Collections.<DiscoveryServer>emptyList()
        );
    }
}
