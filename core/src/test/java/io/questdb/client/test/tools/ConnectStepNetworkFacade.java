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

package io.questdb.client.test.tools;

import io.questdb.client.DefaultHttpClientConfiguration;
import io.questdb.client.HttpClientConfiguration;
import io.questdb.client.network.NetworkFacade;
import io.questdb.client.network.NetworkFacadeImpl;

import java.util.concurrent.atomic.AtomicInteger;

/**
 * The real network with a hook at one step of a connect. The hook runs on
 * the connecting thread, right before the client learns that the step is done.
 * Counts the steps and what they acquire.
 */
public final class ConnectStepNetworkFacade extends NetworkFacadeImpl {
    /**
     * The steps at which the client has no connection yet that a shutdown could break.
     */
    public static final Step[] UNCONNECTED_STEPS = {Step.SOCKET, Step.LOOKUP, Step.CONNECT};
    public final AtomicInteger connects = new AtomicInteger();
    public final AtomicInteger lookups = new AtomicInteger();
    public final AtomicInteger openAddrInfos = new AtomicInteger();
    public final AtomicInteger openSockets = new AtomicInteger();
    public final AtomicInteger sends = new AtomicInteger();
    public final AtomicInteger shutdowns = new AtomicInteger();
    public final AtomicInteger sockets = new AtomicInteger();
    private final Step step;
    public volatile Runnable hook;
    public volatile boolean isLookupFailing;
    public volatile boolean isNonBlockingFailing;
    public volatile boolean isShutdownFailing;

    public ConnectStepNetworkFacade(Step step) {
        this.step = step;
    }

    @Override
    public int close(int fd) {
        openSockets.decrementAndGet();
        return super.close(fd);
    }

    @Override
    public int configureNonBlocking(int fd) {
        int result = isNonBlockingFailing ? -1 : super.configureNonBlocking(fd);
        runHookAt(Step.NON_BLOCKING);
        return result;
    }

    @Override
    public int connectAddrInfo(int fd, long pAddrInfo) {
        connects.incrementAndGet();
        int result = super.connectAddrInfo(fd, pAddrInfo);
        runHookAt(Step.CONNECT);
        return result;
    }

    @Override
    public int connectAddrInfoTimeout(int fd, long pAddrInfo, int timeoutMillis) {
        connects.incrementAndGet();
        int result = super.connectAddrInfoTimeout(fd, pAddrInfo, timeoutMillis);
        runHookAt(Step.CONNECT);
        return result;
    }

    @Override
    public void freeAddrInfo(long pAddrInfo) {
        openAddrInfos.decrementAndGet();
        super.freeAddrInfo(pAddrInfo);
    }

    @Override
    public long getAddrInfo(CharSequence host, int port) {
        lookups.incrementAndGet();
        long addrInfo = isLookupFailing ? -1 : super.getAddrInfo(host, port);
        if (addrInfo != -1) {
            openAddrInfos.incrementAndGet();
        }
        runHookAt(Step.LOOKUP);
        return addrInfo;
    }

    public HttpClientConfiguration newConfiguration() {
        return new DefaultHttpClientConfiguration() {
            @Override
            public NetworkFacade getNetworkFacade() {
                return ConnectStepNetworkFacade.this;
            }
        };
    }

    @Override
    public int sendRaw(int fd, long buffer, int bufferLen) {
        sends.incrementAndGet();
        int result = super.sendRaw(fd, buffer, bufferLen);
        runHookAt(Step.SEND);
        return result;
    }

    @Override
    public int shutdown(int fd) {
        shutdowns.incrementAndGet();
        return isShutdownFailing ? -1 : super.shutdown(fd);
    }

    @Override
    public int socketTcp(boolean blocking) {
        sockets.incrementAndGet();
        openSockets.incrementAndGet();
        int fd = super.socketTcp(blocking);
        runHookAt(Step.SOCKET);
        return fd;
    }

    private void runHookAt(Step step) {
        Runnable hook = this.hook;
        if (hook != null && step == this.step) {
            hook.run();
        }
    }

    public enum Step {
        SOCKET, LOOKUP, CONNECT, NON_BLOCKING, SEND
    }
}
