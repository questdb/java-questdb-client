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
 * Node incarnation: stable registered {@code node_id} + monotonic {@code generation} (&ge; 1).
 */
public final class ManagedIncarnation {
    private final long generation;
    private final String nodeId;

    public ManagedIncarnation(String nodeId, long generation) {
        this.nodeId = StrictMc1Json.validateLowerUuid(nodeId, "owner.node_id");
        if (generation == 0L) {
            throw new ManagedProtocolException(
                    ManagedProtocolException.Kind.INVALID_JSON,
                    "owner.generation must be >= 1"
            );
        }
        this.generation = generation;
    }

    public static ManagedIncarnation fromJsonMap(Map<String, Object> map) {
        StrictMc1Json.requireExactKeys(map, "Incarnation", "node_id", "generation");
        return new ManagedIncarnation(
                StrictMc1Json.requireString(map, "node_id", "Incarnation"),
                StrictMc1Json.parsePositiveCounter(
                        StrictMc1Json.requireString(map, "generation", "Incarnation"),
                        "Incarnation.generation"
                )
        );
    }

    @Override
    public boolean equals(Object o) {
        if (this == o) {
            return true;
        }
        if (!(o instanceof ManagedIncarnation)) {
            return false;
        }
        ManagedIncarnation that = (ManagedIncarnation) o;
        return generation == that.generation && nodeId.equals(that.nodeId);
    }

    public long generation() {
        return generation;
    }

    @Override
    public int hashCode() {
        return Objects.hash(nodeId, Long.valueOf(generation));
    }

    public String nodeId() {
        return nodeId;
    }

    public Map<String, Object> toJsonMap() {
        Map<String, Object> m = new LinkedHashMap<String, Object>(2);
        m.put("generation", Long.toUnsignedString(generation));
        m.put("node_id", nodeId);
        return m;
    }

    @Override
    public String toString() {
        return "ManagedIncarnation{nodeId='" + nodeId + "', generation=" + Long.toUnsignedString(generation) + '}';
    }
}
