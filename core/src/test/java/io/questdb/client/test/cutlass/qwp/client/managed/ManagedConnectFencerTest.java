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
import io.questdb.client.cutlass.qwp.client.managed.ManagedScope;
import org.junit.Assert;
import org.junit.Test;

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
        ManagedCursor c10 = new ManagedCursor(AUTH_ID, DB_ID, 1L, 1L, 10L);
        sm.onSnapshot(c10, ManagedDiscoveryClient.WatchProjection.active(bindingA), t0);
        Assert.assertFalse(sm.isViewStale());

        // Exact duplicate ignored
        Assert.assertEquals(
                CoordinatorWatchStateMachine.EventAction.IGNORED_DUPLICATE,
                sm.onEvent("stream-1", c10, c10, ManagedDiscoveryClient.WatchProjection.active(bindingA), t0 + 1_000L)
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
