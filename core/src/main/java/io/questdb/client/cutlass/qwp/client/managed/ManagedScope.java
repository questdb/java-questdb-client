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
 * Provisioned deployment scope ({@code authority_id}, {@code cluster}, {@code storage_namespace}).
 */
public final class ManagedScope {
    private final String authorityId;
    private final String cluster;
    private final String storageNamespace;

    public ManagedScope(String authorityId, String cluster, String storageNamespace) {
        this.authorityId = StrictMc1Json.validateLowerUuid(authorityId, "scope.authority_id");
        this.cluster = StrictMc1Json.validateClusterName(cluster, "scope.cluster");
        this.storageNamespace = StrictMc1Json.validateStorageNamespace(storageNamespace, "scope.storage_namespace");
    }

    public static ManagedScope fromJsonMap(Map<String, Object> map) {
        StrictMc1Json.requireExactKeys(map, "Scope", "authority_id", "cluster", "storage_namespace");
        return new ManagedScope(
                StrictMc1Json.requireString(map, "authority_id", "Scope"),
                StrictMc1Json.requireString(map, "cluster", "Scope"),
                StrictMc1Json.requireString(map, "storage_namespace", "Scope")
        );
    }

    public String authorityId() {
        return authorityId;
    }

    public String cluster() {
        return cluster;
    }

    @Override
    public boolean equals(Object o) {
        if (this == o) {
            return true;
        }
        if (!(o instanceof ManagedScope)) {
            return false;
        }
        ManagedScope that = (ManagedScope) o;
        return authorityId.equals(that.authorityId)
                && cluster.equals(that.cluster)
                && storageNamespace.equals(that.storageNamespace);
    }

    @Override
    public int hashCode() {
        return Objects.hash(authorityId, cluster, storageNamespace);
    }

    public String storageNamespace() {
        return storageNamespace;
    }

    public Map<String, Object> toJsonMap() {
        Map<String, Object> m = new LinkedHashMap<String, Object>(3);
        m.put("authority_id", authorityId);
        m.put("cluster", cluster);
        m.put("storage_namespace", storageNamespace);
        return m;
    }

    @Override
    public String toString() {
        // Without the cluster, which can be any text, also a key given in place of a name.
        return "ManagedScope{authorityId='" + authorityId + "', storageNamespace='" + storageNamespace + "'}";
    }
}
