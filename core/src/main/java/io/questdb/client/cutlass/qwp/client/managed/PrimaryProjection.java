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
 * Write-authority primary projection inside a {@link DiscoverySnapshot}
 * ({@code managed_types::discovery::PrimaryProjection}).
 *
 * <p>Forward-compatible reason parsing ({@code U-20a}): explicitly recognizes
 * {@link #REASON_PLANNED_UPGRADE} ({@code "planned_upgrade"}) and tolerates any unknown future
 * {@code reason} string on {@code no_active} / {@code binding_refused} without failing JSON
 * decoding or tearing down the discovery WebSocket.
 */
public final class PrimaryProjection {

    /**
     * Wire reason emitted on {@code PrimaryProjection.NoActive} during a planned in-place Primary
     * upgrade ({@code U-20a}, gated on {@code :9093} {@code ?caps=planned_upgrade}).
     */
    public static final String REASON_PLANNED_UPGRADE = "planned_upgrade";

    private final ManagedBinding binding;
    private final Kind kind;
    private final String reason;

    private PrimaryProjection(Kind kind, ManagedBinding binding, String reason) {
        this.kind = kind;
        this.binding = binding;
        this.reason = reason;
    }

    public static PrimaryProjection active(ManagedBinding binding) {
        if (binding == null) {
            throw new IllegalArgumentException("Active PrimaryProjection requires non-null binding");
        }
        return new PrimaryProjection(Kind.ACTIVE, binding, "none");
    }

    public static PrimaryProjection bindingRefused(String reason) {
        return new PrimaryProjection(
                Kind.BINDING_REFUSED,
                null,
                (reason == null || reason.isEmpty()) ? "binding_unverified" : reason
        );
    }

    public static PrimaryProjection fromJsonMap(Map<String, Object> obj) {
        String outcome = StrictMc1Json.requireString(obj, "outcome", "PrimaryProjection");
        if ("active".equals(outcome)) {
            StrictMc1Json.requireExactKeys(obj, "PrimaryProjection.Active", "outcome", "binding");
            ManagedBinding binding = ManagedBinding.fromJsonMap(
                    StrictMc1Json.requireObject(obj, "binding", "PrimaryProjection.Active")
            );
            return active(binding);
        }
        if ("no_active".equals(outcome)) {
            StrictMc1Json.requireExactKeys(obj, "PrimaryProjection.NoActive", "outcome", "reason");
            return noActive(requireCode(obj, "reason", "PrimaryProjection.NoActive"));
        }
        if ("binding_refused".equals(outcome)) {
            StrictMc1Json.requireExactKeys(obj, "PrimaryProjection.BindingRefused", "outcome", "reason");
            return bindingRefused(requireCode(obj, "reason", "PrimaryProjection.BindingRefused"));
        }
        throw new ManagedProtocolException(
                ManagedProtocolException.Kind.INVALID_JSON,
                "unknown PrimaryProjection outcome: " + StrictMc1Json.codeOrLength(outcome)
        );
    }

    public static PrimaryProjection noActive(String reason) {
        return new PrimaryProjection(
                Kind.NO_ACTIVE,
                null,
                (reason == null || reason.isEmpty()) ? "none" : reason
        );
    }

    public ManagedBinding binding() {
        return binding;
    }

    @Override
    public boolean equals(Object o) {
        if (this == o) {
            return true;
        }
        if (!(o instanceof PrimaryProjection)) {
            return false;
        }
        PrimaryProjection that = (PrimaryProjection) o;
        return kind == that.kind
                && Objects.equals(binding, that.binding)
                && Objects.equals(reason, that.reason);
    }

    @Override
    public int hashCode() {
        return Objects.hash(kind, binding, reason);
    }

    public boolean isActive() {
        return kind == Kind.ACTIVE;
    }

    /**
     * Returns {@code true} iff this projection is {@link Kind#NO_ACTIVE} with
     * {@link #REASON_PLANNED_UPGRADE} ({@code "planned_upgrade"}).
     */
    public boolean isPlannedUpgrade() {
        return kind == Kind.NO_ACTIVE && REASON_PLANNED_UPGRADE.equals(reason);
    }

    public Kind kind() {
        return kind;
    }

    public String reason() {
        return reason;
    }

    public Map<String, Object> toJsonMap() {
        Map<String, Object> m = new LinkedHashMap<String, Object>(2);
        if (kind == Kind.ACTIVE) {
            m.put("binding", binding.toJsonMap());
            m.put("outcome", "active");
        } else if (kind == Kind.NO_ACTIVE) {
            m.put("outcome", "no_active");
            m.put("reason", reason);
        } else {
            m.put("outcome", "binding_refused");
            m.put("reason", reason);
        }
        return m;
    }

    @Override
    public String toString() {
        return "PrimaryProjection{kind=" + kind + ", binding=" + binding + ", reason='" + reason + "'}";
    }

    private static String requireCode(Map<String, Object> parent, String key, String context) {
        String raw = StrictMc1Json.requireString(parent, key, context);
        return StrictMc1Json.isCode(raw) ? raw : "malformed_code";
    }

    public enum Kind {
        ACTIVE,
        BINDING_REFUSED,
        NO_ACTIVE
    }
}
