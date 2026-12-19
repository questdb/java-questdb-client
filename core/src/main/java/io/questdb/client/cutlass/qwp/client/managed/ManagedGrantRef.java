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

package io.questdb.client.cutlass.qwp.client.managed;

import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Objects;

/**
 * Primary authority grant reference ({@code operation_id}, {@code order}, {@code owner}).
 */
public final class ManagedGrantRef {
    private final String operationId;
    private final long order;
    private final ManagedIncarnation owner;

    public ManagedGrantRef(String operationId, long order, ManagedIncarnation owner) {
        this.operationId = StrictMc1Json.validateOperationId(operationId, "grant.operation_id");
        if (order == 0L) {
            throw new ManagedProtocolException(
                    ManagedProtocolException.Kind.INVALID_JSON,
                    "grant.order must be >= 1"
            );
        }
        if (owner == null) {
            throw new ManagedProtocolException(
                    ManagedProtocolException.Kind.INVALID_JSON,
                    "grant.owner cannot be null"
            );
        }
        this.order = order;
        this.owner = owner;
    }

    public static ManagedGrantRef fromJsonMap(Map<String, Object> map) {
        StrictMc1Json.requireExactKeys(map, "GrantRef", "operation_id", "order", "owner");
        return new ManagedGrantRef(
                StrictMc1Json.requireString(map, "operation_id", "GrantRef"),
                StrictMc1Json.parsePositiveCounter(
                        StrictMc1Json.requireString(map, "order", "GrantRef"),
                        "GrantRef.order"
                ),
                ManagedIncarnation.fromJsonMap(StrictMc1Json.requireObject(map, "owner", "GrantRef"))
        );
    }

    @Override
    public boolean equals(Object o) {
        if (this == o) {
            return true;
        }
        if (!(o instanceof ManagedGrantRef)) {
            return false;
        }
        ManagedGrantRef that = (ManagedGrantRef) o;
        return order == that.order
                && operationId.equals(that.operationId)
                && owner.equals(that.owner);
    }

    @Override
    public int hashCode() {
        return Objects.hash(operationId, Long.valueOf(order), owner);
    }

    public String operationId() {
        return operationId;
    }

    public long order() {
        return order;
    }

    public ManagedIncarnation owner() {
        return owner;
    }

    public Map<String, Object> toJsonMap() {
        Map<String, Object> m = new LinkedHashMap<String, Object>(3);
        m.put("operation_id", operationId);
        m.put("order", Long.toUnsignedString(order));
        m.put("owner", owner.toJsonMap());
        return m;
    }

    @Override
    public String toString() {
        return "ManagedGrantRef{operationId='" + operationId + "', order=" + Long.toUnsignedString(order)
                + ", owner=" + owner + '}';
    }
}
