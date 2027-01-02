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

package io.questdb.client.impl;

import io.questdb.client.ConnectionHealth;
import io.questdb.client.HttpTokenProvider;
import io.questdb.client.QuestDB;
import io.questdb.client.Query;
import io.questdb.client.Sender;
import io.questdb.client.SenderConnectionListener;
import io.questdb.client.SenderErrorHandler;
import io.questdb.client.cutlass.qwp.client.QwpQueryClient;
import io.questdb.client.cutlass.qwp.client.managed.DiscoveryConnectConfig;
import io.questdb.client.cutlass.qwp.client.managed.ManagedDiscoveryClient;
import io.questdb.client.cutlass.qwp.client.managed.SharedDiscoveryHub;
import io.questdb.client.cutlass.qwp.client.sf.cursor.BackgroundDrainerListener;
import org.jetbrains.annotations.TestOnly;

import java.util.function.Consumer;
import java.util.function.IntFunction;

/**
 * Implementation of {@link QuestDB}. Owns the elastic {@link SenderPool} and
 * {@link QueryClientPool} and a {@link PoolHousekeeper} that reaps idle slots.
 * {@link #borrowQuery()} leases a pooled {@link QueryWorker} and hands back a
 * thin {@link QueryLease} over its reused {@link QueryImpl}; the heavy per-query
 * state is pre-allocated on the worker and the per-submit path is
 * allocation-free, so only the small lease handle is created per borrow (and is
 * routinely scalar-replaced by the JIT in the try-with-resources case).
 */
public final class QuestDBImpl implements QuestDB {

    private final PoolHousekeeper housekeeper;
    private final QueryClientPool queryPool;
    private final SenderPool senderPool;
    private final SharedDiscoveryHub sharedDiscoveryHub;
    private volatile boolean closed;

    public QuestDBImpl(
            String ingestConfig,
            String queryConfig,
            int senderMin,
            int senderMax,
            int queryMin,
            int queryMax,
            long acquireTimeoutMillis,
            long idleTimeoutMillis,
            long maxLifetimeMillis,
            long housekeeperIntervalMillis,
            long queryCloseTimeoutMillis,
            SenderErrorHandler errorHandler,
            SenderConnectionListener connectionListener,
            BackgroundDrainerListener drainerListener
    ) {
        this(ingestConfig, queryConfig, senderMin, senderMax, queryMin, queryMax,
                acquireTimeoutMillis, idleTimeoutMillis, maxLifetimeMillis,
                housekeeperIntervalMillis, queryCloseTimeoutMillis, null,
                errorHandler, connectionListener, drainerListener);
    }

    public QuestDBImpl(
            String ingestConfig,
            String queryConfig,
            int senderMin,
            int senderMax,
            int queryMin,
            int queryMax,
            long acquireTimeoutMillis,
            long idleTimeoutMillis,
            long maxLifetimeMillis,
            long housekeeperIntervalMillis,
            long queryCloseTimeoutMillis,
            HttpTokenProvider tokenProvider,
            SenderErrorHandler errorHandler,
            SenderConnectionListener connectionListener,
            BackgroundDrainerListener drainerListener
    ) {
        this(ingestConfig, queryConfig, senderMin, senderMax, queryMin, queryMax,
                acquireTimeoutMillis, idleTimeoutMillis, maxLifetimeMillis,
                housekeeperIntervalMillis, queryCloseTimeoutMillis, null, null,
                tokenProvider, errorHandler, connectionListener, drainerListener, null, null);
    }

    public QuestDBImpl(
            String ingestConfig,
            String queryConfig,
            int senderMin,
            int senderMax,
            int queryMin,
            int queryMax,
            long acquireTimeoutMillis,
            long idleTimeoutMillis,
            long maxLifetimeMillis,
            long housekeeperIntervalMillis,
            long queryCloseTimeoutMillis,
            HttpTokenProvider tokenProvider,
            SenderErrorHandler errorHandler,
            SenderConnectionListener connectionListener,
            BackgroundDrainerListener drainerListener,
            DiscoveryConnectConfig discoveryConfig
    ) {
        this(ingestConfig, queryConfig, senderMin, senderMax, queryMin, queryMax,
                acquireTimeoutMillis, idleTimeoutMillis, maxLifetimeMillis,
                housekeeperIntervalMillis, queryCloseTimeoutMillis, tokenProvider,
                errorHandler, connectionListener, drainerListener, discoveryConfig, false);
    }

    public QuestDBImpl(
            String ingestConfig,
            String queryConfig,
            int senderMin,
            int senderMax,
            int queryMin,
            int queryMax,
            long acquireTimeoutMillis,
            long idleTimeoutMillis,
            long maxLifetimeMillis,
            long housekeeperIntervalMillis,
            long queryCloseTimeoutMillis,
            HttpTokenProvider tokenProvider,
            SenderErrorHandler errorHandler,
            SenderConnectionListener connectionListener,
            BackgroundDrainerListener drainerListener,
            DiscoveryConnectConfig discoveryConfig,
            boolean defaultAsyncInitialConnect
    ) {
        this(ingestConfig, queryConfig, senderMin, senderMax, queryMin, queryMax,
                acquireTimeoutMillis, idleTimeoutMillis, maxLifetimeMillis,
                housekeeperIntervalMillis, queryCloseTimeoutMillis, null, null,
                tokenProvider, errorHandler, connectionListener, drainerListener, discoveryConfig, null,
                defaultAsyncInitialConnect);
    }

    // Test-only constructor exposing the senderFactory and connectHook seams:
    // production uses the public overload above, which passes null for both ->
    // the real native build/connect paths. White-box error-safety tests in
    // io.questdb.client.test.impl call this to make SenderPool prewarm an
    // observable delegate while QueryClientPool construction throws an Error,
    // exercising the cleanup catch below.
    @TestOnly
    public QuestDBImpl(
            String ingestConfig,
            String queryConfig,
            int senderMin,
            int senderMax,
            int queryMin,
            int queryMax,
            long acquireTimeoutMillis,
            long idleTimeoutMillis,
            long maxLifetimeMillis,
            long housekeeperIntervalMillis,
            IntFunction<Sender> senderFactory,
            Consumer<QwpQueryClient> connectHook
    ) {
        this(ingestConfig, queryConfig, senderMin, senderMax, queryMin, queryMax,
                acquireTimeoutMillis, idleTimeoutMillis, maxLifetimeMillis,
                housekeeperIntervalMillis, QueryClientPool.DEFAULT_CLOSE_QUERY_TIMEOUT_MILLIS,
                senderFactory, connectHook, null, null, null, null, null, null);
    }

    // Full constructor adding the ingest-side errorHandler/connectionListener/
    // drainerListener, applied by SenderPool to every Sender it builds. The
    // 12-arg overload above is the unchanged white-box test seam and delegates
    // here with null callbacks; the public overload delegates here with null
    // test seams.
    QuestDBImpl(
            String ingestConfig,
            String queryConfig,
            int senderMin,
            int senderMax,
            int queryMin,
            int queryMax,
            long acquireTimeoutMillis,
            long idleTimeoutMillis,
            long maxLifetimeMillis,
            long housekeeperIntervalMillis,
            long queryCloseTimeoutMillis,
            IntFunction<Sender> senderFactory,
            Consumer<QwpQueryClient> connectHook,
            HttpTokenProvider tokenProvider,
            SenderErrorHandler errorHandler,
            SenderConnectionListener connectionListener,
            BackgroundDrainerListener drainerListener,
            DiscoveryConnectConfig discoveryConfig,
            ManagedDiscoveryClient injectedDiscoveryClient
    ) {
        this(ingestConfig, queryConfig, senderMin, senderMax, queryMin, queryMax,
                acquireTimeoutMillis, idleTimeoutMillis, maxLifetimeMillis,
                housekeeperIntervalMillis, queryCloseTimeoutMillis, senderFactory, connectHook,
                tokenProvider, errorHandler, connectionListener, drainerListener, discoveryConfig,
                injectedDiscoveryClient, false);
    }

    QuestDBImpl(
            String ingestConfig,
            String queryConfig,
            int senderMin,
            int senderMax,
            int queryMin,
            int queryMax,
            long acquireTimeoutMillis,
            long idleTimeoutMillis,
            long maxLifetimeMillis,
            long housekeeperIntervalMillis,
            long queryCloseTimeoutMillis,
            IntFunction<Sender> senderFactory,
            Consumer<QwpQueryClient> connectHook,
            HttpTokenProvider tokenProvider,
            SenderErrorHandler errorHandler,
            SenderConnectionListener connectionListener,
            BackgroundDrainerListener drainerListener,
            DiscoveryConnectConfig discoveryConfig,
            ManagedDiscoveryClient injectedDiscoveryClient,
            boolean defaultAsyncInitialConnect
    ) {
        SharedDiscoveryHub builtDiscoveryHub = null;
        SenderPool builtSenderPool = null;
        QueryClientPool builtQueryPool = null;
        PoolHousekeeper builtHousekeeper = null;
        try {
            ManagedDiscoveryClient sharedClient = null;
            if (injectedDiscoveryClient != null) {
                builtDiscoveryHub = new SharedDiscoveryHub(injectedDiscoveryClient, false);
                sharedClient = builtDiscoveryHub.sharedClient();
            } else if (discoveryConfig != null) {
                builtDiscoveryHub = new SharedDiscoveryHub(discoveryConfig);
                sharedClient = builtDiscoveryHub.sharedClient();
            }
            builtSenderPool = new SenderPool(
                    ingestConfig, senderMin, senderMax, acquireTimeoutMillis,
                    idleTimeoutMillis, maxLifetimeMillis, senderFactory,
                    // Defer SF startup recovery to the PoolHousekeeper thread so
                    // build() never blocks on a slow / reachable-but-not-acking
                    // server; the housekeeper drives it via runStartupRecoveryStep().
                    true,
                    errorHandler, connectionListener, drainerListener, tokenProvider, sharedClient,
                    defaultAsyncInitialConnect);
            builtQueryPool = new QueryClientPool(
                    queryConfig, queryMin, queryMax, acquireTimeoutMillis,
                    idleTimeoutMillis, maxLifetimeMillis, connectHook, null, tokenProvider, sharedClient);
            builtQueryPool.closeQueryTimeoutMillis(queryCloseTimeoutMillis);
            final ManagedDiscoveryClient discoveryForAbort = sharedClient;
            final PoolHousekeeper[] hkRef = new PoolHousekeeper[1];
            builtHousekeeper = new PoolHousekeeper(
                    builtSenderPool,
                    builtQueryPool,
                    housekeeperIntervalMillis,
                    discoveryForAbort == null ? null : () -> {
                        PoolHousekeeper hk = hkRef[0];
                        if (hk != null) {
                            discoveryForAbort.abortInFlightLookup(hk.thread());
                        }
                    }
            );
            hkRef[0] = builtHousekeeper;
            builtHousekeeper.start();
        } catch (Throwable e) {
            // Catch Throwable, not just RuntimeException: this orchestrator is the
            // direct caller of the SenderPool and QueryClientPool constructors,
            // both of which run heavy native build/connect paths that can throw an
            // Error under -ea (AssertionError, OutOfMemoryError). The pools widened
            // their own prewarm catches to Throwable for exactly this reason; if we
            // only caught RuntimeException here, an Error from QueryClientPool
            // construction (or the housekeeper start) would propagate without
            // closing the already-built SenderPool, stranding its prewarmed
            // delegates' flocks, mmap'd rings, and I/O threads -- the precise leak
            // class this teardown-hardening work exists to kill. The cleanup below
            // is best-effort and rethrows the original failure.
            //
            // Each cleanup step is independently guarded: a Throwable (e.g. an OOM
            // from QueryClientPool.close()'s `new ArrayList<>(all)`, or an Error
            // from the housekeeper join) must never skip the remaining closes. The
            // SenderPool -- owner of the flock/mmap/I/O-thread resources -- is
            // closed before the shared discovery hub so pooled senders tear down
            // cleanly before the shared discovery client and watch close.
            closeQuietly(builtHousekeeper);
            closeQuietly(builtQueryPool);
            closeQuietly(builtSenderPool);
            closeQuietly(builtDiscoveryHub);
            throw e;
        }
        this.sharedDiscoveryHub = builtDiscoveryHub;
        this.senderPool = builtSenderPool;
        this.queryPool = builtQueryPool;
        this.housekeeper = builtHousekeeper;
    }

    @Override
    public Query borrowQuery() {
        return queryPool.acquire().lease();
    }

    @Override
    public Sender borrowSender() {
        return senderPool.borrow();
    }

    @Override
    public ConnectionHealth.Aggregate health() {
        java.util.List<ConnectionHealth> healths = new java.util.ArrayList<>();
        senderPool.collectHealth(healths);
        queryPool.collectHealth(healths);
        return ConnectionHealth.Aggregate.of(healths);
    }

    // synchronized so concurrent close() callers serialize THROUGH the bounded
    // shutdown sequence, not merely through the `closed` flip. `closed` is set
    // before the teardown chain runs, so a plain volatile guard (or a bare CAS)
    // would let a second caller observe closed==true and return while the first
    // is still closing published resources. The monitor makes the losing caller
    // block until the winner finishes, then it enters, sees `closed` and returns
    // a no-op. A pool creator that outlives its finite shutdown wait retains and
    // eventually cleans its unpublished resources on the creator thread; this
    // monitor does not wait past that budget. No deadlock: the teardown steps
    // (markClosing/housekeeper.stop()/queryPool.close()/senderPool.close())
    // never call back into QuestDBImpl.close() on another thread, so nothing
    // contends for this monitor from within the critical section.
    @Override
    public synchronized void close() {
        if (closed) {
            return;
        }
        closed = true;
        // Cancel any in-flight startup SF recovery BEFORE stopping the
        // housekeeper: markClosing() raises the pool's shutdown signal so a
        // recovery step driven on the housekeeper thread bails between slots and
        // the housekeeper join below cannot time out waiting on a fresh slot's
        // recovery drain (C1 fix #1). This only raises the flag; full pool
        // teardown still happens in senderPool.close() further down.
        senderPool.markClosing();
        if (sharedDiscoveryHub != null && housekeeper != null) {
            try {
                sharedDiscoveryHub.sharedClient().abortInFlightLookup(housekeeper.thread());
            } catch (Throwable ignored) {
                // Best-effort abort of any blocking discovery lookup on the housekeeper thread.
            }
        }
        // Independently guarded so a Throwable from one teardown step cannot skip
        // the rest. senderPool is closed last and owns the flock/mmap/I/O-thread
        // resources, so it must run even if housekeeper.stop()/queryPool.close()
        // throws an Error or OOM.
        closeQuietly(housekeeper);
        closeQuietly(queryPool);
        closeQuietly(senderPool);
        closeQuietly(sharedDiscoveryHub);
    }

    @TestOnly
    public SharedDiscoveryHub getSharedDiscoveryHubForTesting() {
        return sharedDiscoveryHub;
    }

    @TestOnly
    public QueryClientPool getQueryPoolForTesting() {
        return queryPool;
    }

    @TestOnly
    public SenderPool getSenderPoolForTesting() {
        return senderPool;
    }

    private static void closeQuietly(PoolHousekeeper housekeeper) {
        if (housekeeper == null) {
            return;
        }
        try {
            housekeeper.stop();
        } catch (Throwable ignored) {
            // Best-effort teardown: never let a stop() failure skip the
            // subsequent pool closes.
        }
    }

    private static void closeQuietly(AutoCloseable closeable) {
        if (closeable == null) {
            return;
        }
        try {
            closeable.close();
        } catch (Throwable ignored) {
            // Best-effort teardown: never let one close() failure skip the
            // remaining closes.
        }
    }

}
