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

import io.questdb.client.cutlass.http.client.HttpClientException;

/**
 * Thrown by {@link QwpQueryClient#connect()} / failover reconnect when no server in the
 * discovered topology satisfies the client's {@code target=}, {@code zone=}, and
 * {@code zone_policy=} constraints (for example, {@code zone_policy=strict} when no same-zone
 * server is present or reachable, or an empty discovery server list).
 */
public class QwpNoEligibleServerException extends HttpClientException {

    private final String clientZone;
    private final String target;
    private final int totalServers;
    private final String zonePolicy;

    public QwpNoEligibleServerException(
            String target,
            String clientZone,
            String zonePolicy,
            int totalServers,
            String message
    ) {
        super(message);
        this.target = target;
        this.clientZone = clientZone;
        this.zonePolicy = zonePolicy;
        this.totalServers = totalServers;
    }

    public String getClientZone() {
        return clientZone;
    }

    public String getTarget() {
        return target;
    }

    public int getTotalServers() {
        return totalServers;
    }

    public String getZonePolicy() {
        return zonePolicy;
    }
}
