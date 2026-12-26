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
 * Closed Raft committed-state cursor {@code {authority_id, database_id, term, leader_id, index}}.
 *
 * <p>Enforces exact D-34 / A5 monotonicity and corruption rules matching Rust
 * {@code coordinator-client::cursor}:
 * <ul>
 *   <li>{@code authority_id} must never change.</li>
 *   <li>{@code database_id} may transition {@code null -> Some(db)}, never {@code Some(a) -> Some(b)} or {@code Some(a) -> null}.</li>
 *   <li>{@code index} is non-decreasing; equal {@code index} requires identical {@code (term, leader_id, database_id)}.</li>
 *   <li>Higher {@code index} requires non-decreasing {@code term} and identical {@code leader_id} within the same {@code term}.</li>
 * </ul>
 */
public final class ManagedCursor {
    private final String authorityId;
    private final String databaseId; // nullable before DB initialization
    private final long index;        // unsigned >= 1
    private final long leaderId;     // unsigned >= 0
    private final long term;         // unsigned >= 1

    public ManagedCursor(String authorityId, String databaseId, long term, long leaderId, long index) {
        this.authorityId = StrictMc1Json.validateLowerUuid(authorityId, "Cursor.authority_id");
        this.databaseId = databaseId == null ? null : StrictMc1Json.validateDataId(databaseId, "Cursor.database_id");
        if (term == 0L) {
            throw new ManagedProtocolException(
                    ManagedProtocolException.Kind.INVALID_JSON,
                    "Cursor.term must be >= 1"
            );
        }
        if (index == 0L) {
            throw new ManagedProtocolException(
                    ManagedProtocolException.Kind.INVALID_JSON,
                    "Cursor.index must be >= 1"
            );
        }
        this.term = term;
        this.leaderId = leaderId;
        this.index = index;
    }

    public static ManagedCursor fromJsonMap(Map<String, Object> map) {
        StrictMc1Json.requireExactKeys(map, "Cursor", "authority_id", "database_id", "term", "leader_id", "index");
        return new ManagedCursor(
                StrictMc1Json.requireString(map, "authority_id", "Cursor"),
                StrictMc1Json.optionalNullableString(map, "database_id", "Cursor"),
                StrictMc1Json.parsePositiveCounter(
                        StrictMc1Json.requireString(map, "term", "Cursor"),
                        "Cursor.term"
                ),
                StrictMc1Json.parseUnsignedCounter(
                        StrictMc1Json.requireString(map, "leader_id", "Cursor"),
                        "Cursor.leader_id"
                ),
                StrictMc1Json.parsePositiveCounter(
                        StrictMc1Json.requireString(map, "index", "Cursor"),
                        "Cursor.index"
                )
        );
    }

    public String authorityId() {
        return authorityId;
    }

    public String databaseId() {
        return databaseId;
    }

    @Override
    public boolean equals(Object o) {
        if (this == o) {
            return true;
        }
        if (!(o instanceof ManagedCursor)) {
            return false;
        }
        ManagedCursor that = (ManagedCursor) o;
        return term == that.term
                && leaderId == that.leaderId
                && index == that.index
                && authorityId.equals(that.authorityId)
                && Objects.equals(databaseId, that.databaseId);
    }

    @Override
    public int hashCode() {
        return Objects.hash(authorityId, databaseId, Long.valueOf(term), Long.valueOf(leaderId), Long.valueOf(index));
    }

    public long index() {
        return index;
    }

    public boolean isStrictlyOlderThan(ManagedCursor candidate) {
        try {
            return validateProgressionTo(candidate) == Relation.NEWER;
        } catch (ManagedProtocolException e) {
            return false;
        }
    }

    public long leaderId() {
        return leaderId;
    }

    public long term() {
        return term;
    }

    public Map<String, Object> toJsonMap() {
        Map<String, Object> m = new LinkedHashMap<String, Object>(5);
        m.put("authority_id", authorityId);
        m.put("database_id", databaseId);
        m.put("index", Long.toUnsignedString(index));
        m.put("leader_id", Long.toUnsignedString(leaderId));
        m.put("term", Long.toUnsignedString(term));
        return m;
    }

    @Override
    public String toString() {
        return "ManagedCursor{authorityId='" + authorityId + "', databaseId='" + databaseId
                + "', term=" + Long.toUnsignedString(term)
                + ", leaderId=" + Long.toUnsignedString(leaderId)
                + ", index=" + Long.toUnsignedString(index) + '}';
    }

    /**
     * Validates that {@code next} is either an exact duplicate of this cursor or strictly newer
     * within the same authority/database lineage.
     */
    public Relation validateProgressionTo(ManagedCursor next) {
        if (next == null) {
            throw new ManagedProtocolException(
                    ManagedProtocolException.Kind.INVALID_JSON,
                    "next cursor cannot be null"
            );
        }
        if (!authorityId.equals(next.authorityId)) {
            throw new ManagedProtocolException(
                    ManagedProtocolException.Kind.AUTHORITY_MISMATCH,
                    "cursor authority_id mismatch: expected " + authorityId + ", got " + next.authorityId
            );
        }
        if (databaseId != null) {
            if (next.databaseId == null) {
                throw new ManagedProtocolException(
                        ManagedProtocolException.Kind.DATABASE_REGRESSION,
                        "cursor database_id regressed from " + databaseId + " to null"
                );
            }
            if (!databaseId.equals(next.databaseId)) {
                throw new ManagedProtocolException(
                        ManagedProtocolException.Kind.DATABASE_MISMATCH,
                        "cursor database_id mismatch: expected " + databaseId + ", got " + next.databaseId
                );
            }
        }
        int indexCmp = Long.compareUnsigned(next.index, index);
        if (indexCmp < 0) {
            throw new ManagedProtocolException(
                    ManagedProtocolException.Kind.INDEX_REGRESSION,
                    "cursor index regressed from " + Long.toUnsignedString(index)
                            + " to " + Long.toUnsignedString(next.index)
            );
        }
        if (indexCmp == 0) {
            if (next.term == term
                    && next.leaderId == leaderId
                    && Objects.equals(databaseId, next.databaseId)) {
                return Relation.DUPLICATE;
            }
            throw new ManagedProtocolException(
                    ManagedProtocolException.Kind.CONFLICTING_HISTORY,
                    "conflicting cursor history at index " + Long.toUnsignedString(index)
            );
        }
        int termCmp = Long.compareUnsigned(next.term, term);
        if (termCmp < 0) {
            throw new ManagedProtocolException(
                    ManagedProtocolException.Kind.TERM_REGRESSION,
                    "cursor term regressed from " + Long.toUnsignedString(term)
                            + " to " + Long.toUnsignedString(next.term)
            );
        }
        if (termCmp == 0 && next.leaderId != leaderId) {
            throw new ManagedProtocolException(
                    ManagedProtocolException.Kind.CONFLICTING_LEADER_IN_TERM,
                    "conflicting leader_id in term " + Long.toUnsignedString(term)
            );
        }
        return Relation.NEWER;
    }

    public void validateScope(ManagedScope scope, String expectedDatabaseId) {
        if (!authorityId.equals(scope.authorityId())) {
            throw new ManagedProtocolException(
                    ManagedProtocolException.Kind.AUTHORITY_MISMATCH,
                    "cursor authority_id does not match scope"
            );
        }
        if (expectedDatabaseId != null && databaseId != null && !expectedDatabaseId.equals(databaseId)) {
            throw new ManagedProtocolException(
                    ManagedProtocolException.Kind.DATABASE_MISMATCH,
                    "cursor database_id does not match expected database_id"
            );
        }
    }

    public enum Relation {
        DUPLICATE,
        NEWER
    }
}
