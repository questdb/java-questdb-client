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
 * Immutable operation intent reference ({@code operation_id}, {@code intent_digest}).
 */
public final class ManagedIntentRef {
    private final String intentDigest;
    private final String operationId;

    public ManagedIntentRef(String operationId, String intentDigest) {
        this.operationId = StrictMc1Json.validateOperationId(operationId, "active_intent.operation_id");
        this.intentDigest = StrictMc1Json.validateHex64(intentDigest, "active_intent.intent_digest");
    }

    public static ManagedIntentRef fromJsonMap(Map<String, Object> map) {
        StrictMc1Json.requireExactKeys(map, "IntentRef", "operation_id", "intent_digest");
        return new ManagedIntentRef(
                StrictMc1Json.requireString(map, "operation_id", "IntentRef"),
                StrictMc1Json.requireString(map, "intent_digest", "IntentRef")
        );
    }

    @Override
    public boolean equals(Object o) {
        if (this == o) {
            return true;
        }
        if (!(o instanceof ManagedIntentRef)) {
            return false;
        }
        ManagedIntentRef that = (ManagedIntentRef) o;
        return operationId.equals(that.operationId) && intentDigest.equals(that.intentDigest);
    }

    @Override
    public int hashCode() {
        return Objects.hash(operationId, intentDigest);
    }

    public String intentDigest() {
        return intentDigest;
    }

    public String operationId() {
        return operationId;
    }

    public Map<String, Object> toJsonMap() {
        Map<String, Object> m = new LinkedHashMap<String, Object>(2);
        m.put("intent_digest", intentDigest);
        m.put("operation_id", operationId);
        return m;
    }

    @Override
    public String toString() {
        return "ManagedIntentRef{operationId='" + operationId + "', intentDigest='" + intentDigest + "'}";
    }
}
