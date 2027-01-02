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

import io.questdb.client.cutlass.qwp.client.QwpQueryClient;
import io.questdb.client.cutlass.qwp.client.TopologyEndpointRouter;
import io.questdb.client.cutlass.qwp.client.managed.DiscoveryServer;
import io.questdb.client.cutlass.qwp.client.managed.DiscoveryServerRole;
import io.questdb.client.cutlass.qwp.client.managed.DiscoverySnapshot;
import io.questdb.client.cutlass.qwp.client.managed.ManagedBinding;
import io.questdb.client.cutlass.qwp.client.managed.ManagedCursor;
import io.questdb.client.cutlass.qwp.client.managed.ManagedGrantRef;
import io.questdb.client.cutlass.qwp.client.managed.ManagedIncarnation;
import io.questdb.client.cutlass.qwp.client.managed.ManagedIntentRef;
import io.questdb.client.cutlass.qwp.client.managed.ManagedScope;
import io.questdb.client.cutlass.qwp.client.managed.PrimaryProjection;
import org.junit.Assert;
import org.junit.Test;

import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

/**
 * Exhaustive unit tests for {@link TopologyEndpointRouter}:
 * ranking lattice ({@code HostState > readReady > ZoneTier > REPLICA > PRIMARY > per-worker shuffle}),
 * {@code target=any|primary|replica}, {@code zone_policy=prefer|strict}, health retention &amp;
 * pruning across topology refreshes, sticky-healthy reset, and watch invalidation checks.
 */
public class TopologyEndpointRouterTest {

    private static final String AUTH_ID = "11111111-1111-4111-8111-111111111111";
    private static final String DB_ID = "22222222-2222-4222-8222-222222222222";
    private static final String DIGEST = "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef";
    private static final String NODE_P = "10000000-0000-4000-8000-000000000001";
    private static final String NODE_R1 = "20000000-0000-4000-8000-000000000002";
    private static final String NODE_R2 = "30000000-0000-4000-8000-000000000003";
    private static final String NODE_R3 = "40000000-0000-4000-8000-000000000004";
    private static final String NODE_R4 = "50000000-0000-4000-8000-000000000005";
    private static final String STORAGE_NS = "sha256:abcdef0123456789abcdef0123456789abcdef0123456789abcdef0123456789";

    @Test
    public void testFullRankingLatticeTargetAnyWithZonePrefer() {
        ManagedBinding binding = makeBinding(NODE_P, 1L, 1L, "wss://p.test:9000", "p.test");
        DiscoveryServer primarySameZone = primary(NODE_P, 1L, 1L, "wss://p.test:9000", "eu-west-1a", true);
        DiscoveryServer replicaSameZoneReady = replica(NODE_R1, 1L, 1L, "wss://r1.test:9000", "eu-west-1a", true);
        DiscoveryServer replicaUnknownZoneReady = replica(NODE_R2, 1L, 1L, "wss://r2.test:9000", null, true);
        DiscoveryServer replicaOtherZoneReady = replica(NODE_R3, 1L, 1L, "wss://r3.test:9000", "eu-west-1b", true);
        DiscoveryServer replicaSameZoneNotReady = replica(NODE_R4, 1L, 1L, "wss://r4.test:9000", "eu-west-1a", false);

        DiscoverySnapshot snap = new DiscoverySnapshot(
                PrimaryProjection.active(binding),
                Arrays.asList(
                        replicaSameZoneNotReady,
                        replicaOtherZoneReady,
                        primarySameZone,
                        replicaUnknownZoneReady,
                        replicaSameZoneReady
                )
        );

        TopologyEndpointRouter router = new TopologyEndpointRouter(
                QwpQueryClient.TARGET_ANY, "eu-west-1a", TopologyEndpointRouter.ZONE_POLICY_PREFER, 42L);
        router.updateTopology(cursor(1L), snap);
        router.beginRound(false);

        // Expected exact order:
        // 1. readReady=true, SAME, REPLICA (r1)
        // 2. readReady=true, SAME, PRIMARY (p) -- same-zone primary BEFORE unknown/cross-zone replica
        // 3. readReady=true, UNKNOWN, REPLICA (r2)
        // 4. readReady=true, OTHER, REPLICA (r3)
        // 5. readReady=false, SAME, REPLICA (r4)
        DiscoveryServer p1 = router.pickNext();
        Assert.assertEquals(NODE_R1, p1.nodeId());
        router.recordTransportError(p1);

        DiscoveryServer p2 = router.pickNext();
        Assert.assertEquals(NODE_P, p2.nodeId());
        router.recordTransportError(p2);

        DiscoveryServer p3 = router.pickNext();
        Assert.assertEquals(NODE_R2, p3.nodeId());
        router.recordTransportError(p3);

        DiscoveryServer p4 = router.pickNext();
        Assert.assertEquals(NODE_R3, p4.nodeId());
        router.recordTransportError(p4);

        DiscoveryServer p5 = router.pickNext();
        Assert.assertEquals(NODE_R4, p5.nodeId());
        router.recordTransportError(p5);

        Assert.assertNull(router.pickNext());
    }

    @Test
    public void testTargetAnyZoneUnsetPrefersAllReplicasBeforePrimary() {
        ManagedBinding binding = makeBinding(NODE_P, 1L, 1L, "wss://p.test:9000", "p.test");
        DiscoveryServer primaryA = primary(NODE_P, 1L, 1L, "wss://p.test:9000", "eu-west-1a", true);
        DiscoveryServer replicaB = replica(NODE_R1, 1L, 1L, "wss://r1.test:9000", "eu-west-1b", true);
        DiscoveryServer replicaC = replica(NODE_R2, 1L, 1L, "wss://r2.test:9000", "us-east-1a", true);

        TopologyEndpointRouter router = new TopologyEndpointRouter(
                QwpQueryClient.TARGET_ANY, null, TopologyEndpointRouter.ZONE_POLICY_PREFER, 7L);
        router.updateTopology(cursor(1L), new DiscoverySnapshot(
                PrimaryProjection.active(binding), Arrays.asList(primaryA, replicaB, replicaC)));
        router.beginRound(false);

        DiscoveryServer first = router.pickNext();
        Assert.assertEquals(DiscoveryServerRole.REPLICA, first.role());
        router.recordTransportError(first);

        DiscoveryServer second = router.pickNext();
        Assert.assertEquals(DiscoveryServerRole.REPLICA, second.role());
        router.recordTransportError(second);

        DiscoveryServer third = router.pickNext();
        Assert.assertEquals(DiscoveryServerRole.PRIMARY, third.role());
        router.recordTransportError(third);
        Assert.assertNull(router.pickNext());
    }

    @Test
    public void testTargetFiltersAndStrictZonePolicy() {
        ManagedBinding binding = makeBinding(NODE_P, 1L, 1L, "wss://p.test:9000", "p.test");
        DiscoveryServer primaryOtherZone = primary(NODE_P, 1L, 1L, "wss://p.test:9000", "eu-west-1b", true);
        DiscoveryServer replicaSameZone = replica(NODE_R1, 1L, 1L, "wss://r1.test:9000", "eu-west-1a", true);
        DiscoveryServer replicaOtherZone = replica(NODE_R2, 1L, 1L, "wss://r2.test:9000", "eu-west-1b", true);
        DiscoveryServer replicaUnknownZone = replica(NODE_R3, 1L, 1L, "wss://r3.test:9000", null, true);

        DiscoverySnapshot snap = new DiscoverySnapshot(
                PrimaryProjection.active(binding),
                Arrays.asList(primaryOtherZone, replicaSameZone, replicaOtherZone, replicaUnknownZone)
        );

        // target=replica + zone_policy=strict -> ONLY replicaSameZone is eligible (filters OTHER and UNKNOWN).
        TopologyEndpointRouter strictReplica = new TopologyEndpointRouter(
                QwpQueryClient.TARGET_REPLICA, "eu-west-1a", TopologyEndpointRouter.ZONE_POLICY_STRICT, 1L);
        strictReplica.updateTopology(cursor(1L), snap);
        TopologyEndpointRouter.EligibilitySummary sum = strictReplica.summarizeEligibility();
        Assert.assertEquals(4, sum.totalServers);
        Assert.assertEquals(3, sum.targetMatched);
        Assert.assertEquals(1, sum.eligible);

        DiscoveryServer picked = strictReplica.pickNext();
        Assert.assertEquals(NODE_R1, picked.nodeId());
        strictReplica.recordTransportError(picked);
        Assert.assertNull(strictReplica.pickNext());

        // target=primary + zone_policy=prefer -> follows primary across zones.
        TopologyEndpointRouter preferPrimary = new TopologyEndpointRouter(
                QwpQueryClient.TARGET_PRIMARY, "eu-west-1a", TopologyEndpointRouter.ZONE_POLICY_PREFER, 1L);
        preferPrimary.updateTopology(cursor(1L), snap);
        Assert.assertEquals(NODE_P, preferPrimary.pickNext().nodeId());

        // target=primary + zone_policy=strict -> refuses cross-zone primary!
        TopologyEndpointRouter strictPrimary = new TopologyEndpointRouter(
                QwpQueryClient.TARGET_PRIMARY, "eu-west-1a", TopologyEndpointRouter.ZONE_POLICY_STRICT, 1L);
        strictPrimary.updateTopology(cursor(1L), snap);
        Assert.assertEquals(0, strictPrimary.summarizeEligibility().eligible);
        Assert.assertNull(strictPrimary.pickNext());
    }

    @Test
    public void testHealthPersistencePruningAndStickyHealthyReset() {
        DiscoveryServer r1 = replica(NODE_R1, 1L, 1L, "wss://r1.test:9000", "eu-west-1a", true);
        DiscoveryServer r2 = replica(NODE_R2, 1L, 1L, "wss://r2.test:9000", "eu-west-1b", true);

        TopologyEndpointRouter router = new TopologyEndpointRouter(
                QwpQueryClient.TARGET_ANY, "eu-west-1a", TopologyEndpointRouter.ZONE_POLICY_PREFER, 1L);
        router.updateTopology(cursor(1L), DiscoverySnapshot.noActive("none", Arrays.asList(r1, r2)));
        // Mark r1 failed, r2 healthy (cross-zone).
        router.recordTransportError(r1);
        router.recordSuccess(r2);

        // Topology refresh keeping same (nodeId, gen, rev) preserves health: HEALTHY r2 outranks TRANSPORT_ERROR r1.
        router.updateTopology(cursor(2L), DiscoverySnapshot.noActive("none", Arrays.asList(r1, r2)));
        router.beginRound(false);
        Assert.assertEquals(NODE_R2, router.pickNext().nodeId());

        // beginRound(true) resets cross-zone HEALTHY (r2) and failed r1 back to UNKNOWN so same-zone r1 wins again!
        router.beginRound(true);
        Assert.assertEquals(NODE_R1, router.pickNext().nodeId());

        // Now mark same-zone r1 HEALTHY; beginRound(true) keeps sticky-Healthy r1!
        router.recordSuccess(r1);
        router.beginRound(true);
        Assert.assertEquals(NODE_R1, router.pickNext().nodeId());

        // Bumping endpoint_revision for r1 resets its prior health key (new ServerKey).
        DiscoveryServer r1Rev2 = replica(NODE_R1, 1L, 2L, "wss://r1-new.test:9000", "eu-west-1a", true);
        router.recordTransportError(r1);
        router.updateTopology(cursor(3L), DiscoverySnapshot.noActive("none", Arrays.asList(r1Rev2, r2)));
        router.beginRound(false);
        // r1Rev2 is UNKNOWN (outranks failed r1 which was pruned) and SAME zone.
        Assert.assertEquals(NODE_R1, router.pickNext().nodeId());
        Assert.assertEquals(2L, router.pickNext().endpointRevision());
    }

    @Test
    public void testPerWorkerShuffleDistributesAcrossEqualRankReplicas() {
        List<DiscoveryServer> replicas = Arrays.asList(
                replica(NODE_R1, 1L, 1L, "wss://r1.test:9000", "eu-west-1a", true),
                replica(NODE_R2, 1L, 1L, "wss://r2.test:9000", "eu-west-1a", true),
                replica(NODE_R3, 1L, 1L, "wss://r3.test:9000", "eu-west-1a", true)
        );
        DiscoverySnapshot sharedSnapshot = DiscoverySnapshot.noActive("none", replicas);
        Map<String, Integer> firstPickCounts = new HashMap<>();
        for (int worker = 0; worker < 120; worker++) {
            TopologyEndpointRouter router = new TopologyEndpointRouter(
                    QwpQueryClient.TARGET_REPLICA, "eu-west-1a", TopologyEndpointRouter.ZONE_POLICY_PREFER, 1000L + worker);
            router.updateTopology(cursor(1L), sharedSnapshot);
            String pickedId = router.pickNext().nodeId();
            Integer prev = firstPickCounts.get(pickedId);
            firstPickCounts.put(pickedId, Integer.valueOf(prev == null ? 1 : prev.intValue() + 1));
        }
        // All 3 replicas must receive a healthy share of workers (none starved, no piling on index 0).
        Assert.assertEquals(3, firstPickCounts.size());
        for (Map.Entry<String, Integer> e : firstPickCounts.entrySet()) {
            Assert.assertTrue("replica " + e.getKey() + " got only " + e.getValue() + " picks",
                    e.getValue().intValue() >= 20);
        }
    }

    @Test
    public void testConnectedServerInvalidationChecks() {
        ManagedBinding binding = makeBinding(NODE_P, 1L, 1L, "wss://p.test:9000", "p.test");
        DiscoveryServer p = primary(NODE_P, 1L, 1L, "wss://p.test:9000", "eu-west-1a", true);
        DiscoveryServer r1 = replica(NODE_R1, 1L, 1L, "wss://r1.test:9000", "eu-west-1a", true);
        DiscoveryServer r2 = replica(NODE_R2, 1L, 1L, "wss://r2.test:9000", "eu-west-1a", true);

        TopologyEndpointRouter router = new TopologyEndpointRouter(
                QwpQueryClient.TARGET_REPLICA, "eu-west-1a", TopologyEndpointRouter.ZONE_POLICY_STRICT, 1L);
        router.updateTopology(cursor(1L), new DiscoverySnapshot(PrimaryProjection.active(binding), Arrays.asList(p, r1)));
        Assert.assertTrue(router.isConnectedServerStillValid(r1));

        // Adding r2 does NOT invalidate r1.
        router.updateTopology(cursor(2L), new DiscoverySnapshot(PrimaryProjection.active(binding), Arrays.asList(p, r1, r2)));
        Assert.assertTrue(router.isConnectedServerStillValid(r1));

        // r1 becomes read_ready=false -> invalidated!
        DiscoveryServer r1NotReady = replica(NODE_R1, 1L, 1L, "wss://r1.test:9000", "eu-west-1a", false);
        router.updateTopology(cursor(3L), new DiscoverySnapshot(PrimaryProjection.active(binding), Arrays.asList(p, r1NotReady, r2)));
        Assert.assertFalse(router.isConnectedServerStillValid(r1));

        // r1 promoted to primary while target=replica -> invalidated!
        ManagedBinding bindingR1 = makeBinding(NODE_R1, 1L, 1L, "wss://r1.test:9000", "r1.test");
        DiscoveryServer r1Promoted = primary(NODE_R1, 1L, 1L, "wss://r1.test:9000", "eu-west-1a", true);
        router.updateTopology(cursor(4L), new DiscoverySnapshot(PrimaryProjection.active(bindingR1), Arrays.asList(r1Promoted, r2)));
        Assert.assertFalse(router.isConnectedServerStillValid(r1));

        // r1 removed/revoked -> invalidated!
        router.updateTopology(cursor(5L), DiscoverySnapshot.noActive("none", Collections.singletonList(r2)));
        Assert.assertFalse(router.isConnectedServerStillValid(r1));
    }

    private static ManagedCursor cursor(long index) {
        return new ManagedCursor(AUTH_ID, DB_ID, 1L, 1L, index);
    }

    private static ManagedBinding makeBinding(String nodeId, long gen, long rev, String origin, String tlsId) {
        return new ManagedBinding(
                new ManagedScope(AUTH_ID, "prod", STORAGE_NS),
                DB_ID,
                new ManagedIntentRef("op-1", DIGEST),
                1L,
                new ManagedGrantRef("op-1", 1L, new ManagedIncarnation(nodeId, gen)),
                rev,
                origin,
                tlsId
        );
    }

    private static DiscoveryServer primary(String nodeId, long gen, long rev, String origin, String zone, boolean ready) {
        String host = origin.substring("wss://".length(), origin.lastIndexOf(':'));
        return new DiscoveryServer(nodeId, gen, rev, DiscoveryServerRole.PRIMARY, origin, host, zone, ready);
    }

    private static DiscoveryServer replica(String nodeId, long gen, long rev, String origin, String zone, boolean ready) {
        String host = origin.substring("wss://".length(), origin.lastIndexOf(':'));
        return new DiscoveryServer(nodeId, gen, rev, DiscoveryServerRole.REPLICA, origin, host, zone, ready);
    }
}
