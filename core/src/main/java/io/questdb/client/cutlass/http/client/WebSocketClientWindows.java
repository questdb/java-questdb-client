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

package io.questdb.client.cutlass.http.client;

import io.questdb.client.HttpClientConfiguration;
import io.questdb.client.network.FDSet;
import io.questdb.client.network.IOOperation;
import io.questdb.client.network.Net;
import io.questdb.client.network.SelectFacade;
import io.questdb.client.network.SelectFacadeImpl;
import io.questdb.client.network.SocketFactory;
import io.questdb.client.std.Misc;

/**
 * Windows-specific WebSocket client using select and doorbell-assisted read waits for I/O waiting.
 */
public class WebSocketClientWindows extends WebSocketClient {
    private final Object cancelLock = new Object();
    private final SelectFacade sf;
    private volatile int cancelDoorbell = -1;
    private FDSet fdSet;
    private volatile boolean trafficClosed;

    public WebSocketClientWindows(HttpClientConfiguration configuration, SocketFactory socketFactory) {
        super(configuration, socketFactory);
        try {
            this.fdSet = new FDSet(configuration.getWaitQueueCapacity());
            this.sf = configuration.getSelectFacade();
            this.cancelDoorbell = Net.doorbellCreate();
            if (cancelDoorbell < 0) {
                throw new HttpClientException("could not create cancel doorbell [errno=").put(nf.errno()).put(']');
            }
        } catch (Throwable t) {
            close();
            throw t;
        }
    }

    @Override
    public void close() {
        synchronized (cancelLock) {
            if (cancelDoorbell >= 0) {
                Net.doorbellClose(cancelDoorbell);
                cancelDoorbell = -1;
            }
        }
        super.close();
        this.fdSet = Misc.free(fdSet);
    }

    @Override
    public void closeTraffic() {
        super.closeTraffic();
        synchronized (cancelLock) {
            trafficClosed = true;
            if (cancelDoorbell >= 0) {
                Net.doorbellRing(cancelDoorbell);
            }
        }
    }

    @Override
    public void disconnect() {
        super.disconnect();
        synchronized (cancelLock) {
            if (trafficClosed && cancelDoorbell >= 0) {
                // Allocate the replacement event before closing the old handle so a
                // creation failure fails closed (leaving trafficClosed true and never
                // masking an original connect/TLS exception during error cleanup).
                int fresh = Net.doorbellCreate();
                if (fresh >= 0) {
                    Net.doorbellClose(cancelDoorbell);
                    cancelDoorbell = fresh;
                    trafficClosed = false;
                }
            }
        }
    }

    @Override
    protected void ioWait(int timeout, int op) {
        if (trafficClosed) {
            throw new HttpClientException("socket traffic closed");
        }
        // On Windows, shutdown(SD_BOTH) + CancelIoEx does not reliably wake a thread parked
        // in Winsock select() when the peer is silent. Use WSAEventSelect + cancelDoorbell
        // for default READ waits so closeTraffic() cancels stalled TLS/upgrade waits promptly.
        int db = cancelDoorbell;
        if (op == IOOperation.READ && sf == SelectFacadeImpl.INSTANCE && db >= 0) {
            int n = Net.awaitReadableOrRing(socket.getFd(), db, timeout);
            if (trafficClosed) {
                throw new HttpClientException("socket traffic closed");
            }
            dieWaiting(n);
            return;
        }
        final long readAddr;
        final long writeAddr;
        fdSet.clear();
        fdSet.add(socket.getFd());
        fdSet.setCount(1);
        if (op == IOOperation.READ) {
            readAddr = fdSet.address();
            writeAddr = 0;
        } else {
            readAddr = 0;
            writeAddr = fdSet.address();
        }
        int n = sf.select(readAddr, writeAddr, 0, timeout);
        if (trafficClosed) {
            throw new HttpClientException("socket traffic closed");
        }
        dieWaiting(n);
    }

    @Override
    protected void setupIoWait() {
        // no-op on Windows
    }
}
