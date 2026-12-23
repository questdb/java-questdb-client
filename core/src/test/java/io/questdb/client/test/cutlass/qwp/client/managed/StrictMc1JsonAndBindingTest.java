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

package io.questdb.client.test.cutlass.qwp.client.managed;

import io.questdb.client.cutlass.qwp.client.managed.ManagedBinding;
import io.questdb.client.cutlass.qwp.client.managed.ManagedCursor;
import io.questdb.client.cutlass.qwp.client.managed.ManagedGrantRef;
import io.questdb.client.cutlass.qwp.client.managed.ManagedIncarnation;
import io.questdb.client.cutlass.qwp.client.managed.ManagedIntentRef;
import io.questdb.client.cutlass.qwp.client.managed.ManagedProtocolException;
import io.questdb.client.cutlass.qwp.client.managed.ManagedScope;
import io.questdb.client.cutlass.qwp.client.managed.StrictMc1Json;
import org.junit.Assert;
import org.junit.Test;

import java.nio.charset.StandardCharsets;
import java.util.Base64;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Random;
import java.util.UUID;

public class StrictMc1JsonAndBindingTest {

    private static final String AUTH_ID = "11111111-1111-4111-8111-111111111111";
    private static final String DB_ID = "44444444-4444-4444-8444-444444444444";
    private static final String DIGEST_AA = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa";
    private static final String DIGEST_BB = "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb";
    private static final String NODE_ID = "22222222-2222-4222-8222-222222222222";

    @Test
    public void testBindingCanonicalParityWithRustMc1() {
        ManagedBinding binding = sampleBinding(1L, 2L, 3L, 4L, "wss://qdb-a.internal:9000/write/v4");
        String expectedCanonical = "{"
                + "\"active_intent\":{\"intent_digest\":\"" + DIGEST_BB + "\",\"operation_id\":\"init-1\"},"
                + "\"database_id\":\"" + DB_ID + "\","
                + "\"endpoint_revision\":\"4\","
                + "\"epoch\":\"1\","
                + "\"grant\":{\"operation_id\":\"init-1\",\"order\":\"2\",\"owner\":{\"generation\":\"3\",\"node_id\":\"" + NODE_ID + "\"}},"
                + "\"qwp_origin\":\"wss://qdb-a.internal:9000/write/v4\","
                + "\"scope\":{\"authority_id\":\"" + AUTH_ID + "\",\"cluster\":\"prod\",\"storage_namespace\":\"sha256:" + DIGEST_AA + "\"},"
                + "\"tls_identity\":\"qdb-a.internal\""
                + "}";
        Assert.assertEquals(expectedCanonical, binding.canonicalJson());
        String expectedB64 = Base64.getUrlEncoder().withoutPadding()
                .encodeToString(expectedCanonical.getBytes(StandardCharsets.US_ASCII));
        Assert.assertEquals(expectedB64, binding.base64UrlBinding());
        Assert.assertFalse(binding.base64UrlBinding().contains("="));
        Assert.assertEquals(binding, ManagedBinding.parseCanonicalHeader(binding.base64UrlBinding()));
        Assert.assertEquals("qdb-a.internal", binding.parsedHost());
        Assert.assertEquals(9000, binding.parsedPort());
        Assert.assertEquals("/write/v4", binding.parsedPath());
    }

    @Test
    public void testBindingRejectsMalformedNonCanonicalAndOversizedHeaders() {
        ManagedBinding valid = sampleBinding(1L, 1L, 1L, 1L, "wss://qdb-a.internal:9000/write/v4");

        // Padded base64url refused
        assertProtocolKind(ManagedProtocolException.Kind.BINDING_INVALID, () ->
                ManagedBinding.parseCanonicalHeader(valid.base64UrlBinding() + "="));

        // Non-canonical whitespace inside JSON refused
        String spacedJson = " " + valid.canonicalJson();
        String spacedB64 = Base64.getUrlEncoder().withoutPadding()
                .encodeToString(spacedJson.getBytes(StandardCharsets.US_ASCII));
        assertProtocolKind(ManagedProtocolException.Kind.NON_CANONICAL_JSON, () ->
                ManagedBinding.parseCanonicalHeader(spacedB64));

        // Unsorted keys refused as non-canonical
        String unsortedJson = "{"
                + "\"tls_identity\":\"qdb-a.internal\","
                + "\"active_intent\":{\"intent_digest\":\"" + DIGEST_BB + "\",\"operation_id\":\"init-1\"},"
                + "\"database_id\":\"" + DB_ID + "\","
                + "\"endpoint_revision\":\"1\","
                + "\"epoch\":\"1\","
                + "\"grant\":{\"operation_id\":\"init-1\",\"order\":\"1\",\"owner\":{\"generation\":\"1\",\"node_id\":\"" + NODE_ID + "\"}},"
                + "\"qwp_origin\":\"wss://qdb-a.internal:9000/write/v4\","
                + "\"scope\":{\"authority_id\":\"" + AUTH_ID + "\",\"cluster\":\"prod\",\"storage_namespace\":\"sha256:" + DIGEST_AA + "\"}"
                + "}";
        String unsortedB64 = Base64.getUrlEncoder().withoutPadding()
                .encodeToString(unsortedJson.getBytes(StandardCharsets.US_ASCII));
        assertProtocolKind(ManagedProtocolException.Kind.NON_CANONICAL_JSON, () ->
                ManagedBinding.parseCanonicalHeader(unsortedB64));

        // Oversized (> 5462 B) refused
        StringBuilder oversized = new StringBuilder(ManagedBinding.MAX_BINDING_HEADER_BYTES + 10);
        for (int i = 0; i < ManagedBinding.MAX_BINDING_HEADER_BYTES + 1; i++) {
            oversized.append('A');
        }
        assertProtocolKind(ManagedProtocolException.Kind.BINDING_TOO_LARGE, () ->
                ManagedBinding.parseCanonicalHeader(oversized.toString()));

        // Plaintext ws:// refused
        assertProtocolKind(ManagedProtocolException.Kind.BINDING_INVALID, () ->
                sampleBinding(1L, 1L, 1L, 1L, "ws://qdb-a.internal:9000/write/v4"));

        // Userinfo / fragment refused
        assertProtocolKind(ManagedProtocolException.Kind.BINDING_INVALID, () ->
                sampleBinding(1L, 1L, 1L, 1L, "wss://user:pass@qdb-a.internal:9000/write/v4"));
        assertProtocolKind(ManagedProtocolException.Kind.BINDING_INVALID, () ->
                sampleBinding(1L, 1L, 1L, 1L, "wss://qdb-a.internal:9000/write/v4#frag"));

        // QuestDB LONG_NULL sentinel DataID refused
        assertProtocolKind(ManagedProtocolException.Kind.INVALID_JSON, () ->
                new ManagedBinding(
                        new ManagedScope(AUTH_ID, "prod", "sha256:" + DIGEST_AA),
                        StrictMc1Json.QUESTDB_LONG_NULL_UUID,
                        new ManagedIntentRef("init-1", DIGEST_BB),
                        1L,
                        new ManagedGrantRef("init-1", 1L, new ManagedIncarnation(NODE_ID, 1L)),
                        1L,
                        "wss://qdb-a.internal:9000/write/v4",
                        "qdb-a.internal"
                ));
    }

    @Test
    public void testCursorProgressionMonotonicityAndCorruptionChecks() {
        ManagedCursor c1 = new ManagedCursor(AUTH_ID, null, 1L, 1L, 10L);
        ManagedCursor c1Dup = new ManagedCursor(AUTH_ID, null, 1L, 1L, 10L);
        ManagedCursor c2 = new ManagedCursor(AUTH_ID, DB_ID, 1L, 1L, 11L);
        ManagedCursor c3 = new ManagedCursor(AUTH_ID, DB_ID, 2L, 2L, 12L);
        // Unsigned u64 > Long.MAX_VALUE
        long hugeIdx = Long.parseUnsignedLong("18446744073709551615");
        ManagedCursor cHuge = new ManagedCursor(AUTH_ID, DB_ID, 2L, 2L, hugeIdx);

        Assert.assertEquals(ManagedCursor.Relation.DUPLICATE, c1.validateProgressionTo(c1Dup));
        Assert.assertEquals(ManagedCursor.Relation.NEWER, c1.validateProgressionTo(c2));
        Assert.assertEquals(ManagedCursor.Relation.NEWER, c2.validateProgressionTo(c3));
        Assert.assertEquals(ManagedCursor.Relation.NEWER, c3.validateProgressionTo(cHuge));

        // Index regression (same database_id, lower index)
        assertProtocolKind(ManagedProtocolException.Kind.INDEX_REGRESSION, () -> c3.validateProgressionTo(c2));
        // Term regression with higher index
        assertProtocolKind(ManagedProtocolException.Kind.TERM_REGRESSION, () ->
                c3.validateProgressionTo(new ManagedCursor(AUTH_ID, DB_ID, 1L, 1L, 13L)));
        // Equal index with different term/leader is conflicting history
        assertProtocolKind(ManagedProtocolException.Kind.CONFLICTING_HISTORY, () ->
                c2.validateProgressionTo(new ManagedCursor(AUTH_ID, DB_ID, 2L, 1L, 11L)));
        // Same term with different leader is corruption
        assertProtocolKind(ManagedProtocolException.Kind.CONFLICTING_LEADER_IN_TERM, () ->
                c2.validateProgressionTo(new ManagedCursor(AUTH_ID, DB_ID, 1L, 2L, 15L)));
        // Database regression (Some -> null)
        assertProtocolKind(ManagedProtocolException.Kind.DATABASE_REGRESSION, () ->
                c2.validateProgressionTo(new ManagedCursor(AUTH_ID, null, 1L, 1L, 15L)));
        // Database mismatch (Some(a) -> Some(b))
        assertProtocolKind(ManagedProtocolException.Kind.DATABASE_MISMATCH, () ->
                c2.validateProgressionTo(new ManagedCursor(AUTH_ID, "55555555-5555-4555-8555-555555555555", 1L, 1L, 15L)));
        // Authority mismatch
        assertProtocolKind(ManagedProtocolException.Kind.AUTHORITY_MISMATCH, () ->
                c2.validateProgressionTo(new ManagedCursor("99999999-9999-4999-8999-999999999999", DB_ID, 1L, 1L, 15L)));
    }

    @Test
    public void testFirstMismatchFieldClassifiesEndpointReuseFields() {
        ManagedBinding base = sampleBinding(1L, 1L, 1L, 1L, "wss://qdb.internal:9000/write/v4");
        ManagedBinding gen2 = sampleBinding(1L, 1L, 2L, 1L, "wss://qdb.internal:9000/write/v4");
        ManagedBinding rev2 = sampleBinding(1L, 1L, 1L, 2L, "wss://qdb.internal:9000/write/v4");
        ManagedBinding epoch2 = sampleBinding(2L, 1L, 1L, 1L, "wss://qdb.internal:9000/write/v4");
        ManagedBinding order2 = sampleBinding(1L, 2L, 1L, 1L, "wss://qdb.internal:9000/write/v4");

        Assert.assertNull(base.firstMismatchField(base));
        Assert.assertEquals("grant.owner.generation", base.firstMismatchField(gen2));
        Assert.assertEquals("endpoint_revision", base.firstMismatchField(rev2));
        Assert.assertEquals("epoch", base.firstMismatchField(epoch2));
        Assert.assertEquals("grant.order", base.firstMismatchField(order2));
    }

    @Test
    public void testRandomizedBindingAndCursorRoundTripProperties() {
        Random rnd = new Random(0x51A1C0DEL);
        for (int i = 0; i < 300; i++) {
            String auth = new UUID(rnd.nextLong(), rnd.nextLong()).toString();
            String db = new UUID(rnd.nextLong(), rnd.nextLong()).toString();
            if (StrictMc1Json.QUESTDB_LONG_NULL_UUID.equals(db)) {
                db = DB_ID;
            }
            String node = new UUID(rnd.nextLong(), rnd.nextLong()).toString();
            long epoch = (rnd.nextLong() & Long.MAX_VALUE) | 1L;
            long order = (rnd.nextLong() & Long.MAX_VALUE) | 1L;
            long gen = (rnd.nextLong() & Long.MAX_VALUE) | 1L;
            long epRev = (rnd.nextLong() & Long.MAX_VALUE) | 1L;
            int port = 1024 + rnd.nextInt(60_000);
            ManagedBinding b = new ManagedBinding(
                    new ManagedScope(auth, "cluster-" + i, "sha256:" + DIGEST_AA),
                    db,
                    new ManagedIntentRef("op-" + i, DIGEST_BB),
                    epoch,
                    new ManagedGrantRef("op-" + i, order, new ManagedIncarnation(node, gen)),
                    epRev,
                    "wss://node-" + i + ".internal:" + port + "/write/v4",
                    "node-" + i + ".internal"
            );
            ManagedBinding parsed = ManagedBinding.parseCanonicalHeader(b.base64UrlBinding());
            Assert.assertEquals(b, parsed);
            Assert.assertEquals(b.canonicalJson(), parsed.canonicalJson());
            Assert.assertEquals(b.base64UrlBinding(), parsed.base64UrlBinding());
        }
    }

    @Test
    public void testStrictJsonRejectsDuplicatesFloatsDepthAndTrailingBytes() {
        // Literal duplicate key
        assertProtocolKind(ManagedProtocolException.Kind.DUPLICATE_JSON_KEY, () ->
                StrictMc1Json.parseObject("{\"a\":\"1\",\"a\":\"2\"}".getBytes(StandardCharsets.UTF_8), 1024));
        // Escaped duplicate key (\u0061 == 'a')
        assertProtocolKind(ManagedProtocolException.Kind.DUPLICATE_JSON_KEY, () ->
                StrictMc1Json.parseObject("{\"a\":\"1\",\"\\u0061\":\"2\"}".getBytes(StandardCharsets.UTF_8), 1024));
        // Float rejected
        assertProtocolKind(ManagedProtocolException.Kind.FLOAT_NOT_ALLOWED, () ->
                StrictMc1Json.parseObject("{\"x\":1.5}".getBytes(StandardCharsets.UTF_8), 1024));
        assertProtocolKind(ManagedProtocolException.Kind.FLOAT_NOT_ALLOWED, () ->
                StrictMc1Json.parseObject("{\"x\":1e5}".getBytes(StandardCharsets.UTF_8), 1024));
        // Trailing garbage rejected
        assertProtocolKind(ManagedProtocolException.Kind.INVALID_JSON, () ->
                StrictMc1Json.parseObject("{\"a\":1} trailing".getBytes(StandardCharsets.UTF_8), 1024));
        // Excessive nesting depth rejected
        StringBuilder deep = new StringBuilder();
        for (int i = 0; i < 20; i++) {
            deep.append("{\"a\":");
        }
        deep.append("1");
        for (int i = 0; i < 20; i++) {
            deep.append('}');
        }
        assertProtocolKind(ManagedProtocolException.Kind.INVALID_JSON, () ->
                StrictMc1Json.parseObject(deep.toString().getBytes(StandardCharsets.UTF_8), 4096));
        // Non-ASCII forbidden in canonical output
        Map<String, Object> nonAscii = new LinkedHashMap<String, Object>();
        nonAscii.put("k", "héllo");
        assertProtocolKind(ManagedProtocolException.Kind.INVALID_JSON, () ->
                StrictMc1Json.encodeCanonical(nonAscii));
        // requireExactKeys rejects missing required fields and unexpected extra fields
        Map<String, Object> validObj = StrictMc1Json.parseObject("{\"a\":\"1\",\"b\":\"2\"}".getBytes(StandardCharsets.UTF_8), 1024);
        StrictMc1Json.requireExactKeys(validObj, "ctx", "a", "b");
        assertProtocolKind(ManagedProtocolException.Kind.MISSING_REQUIRED_FIELD, () ->
                StrictMc1Json.requireExactKeys(validObj, "ctx", "a", "b", "c"));
        assertProtocolKind(ManagedProtocolException.Kind.UNEXPECTED_FIELD, () ->
                StrictMc1Json.requireExactKeys(validObj, "ctx", "a"));
    }

    /**
     * The peer can echo a configured value where a name of the protocol belongs.
     */
    @Test
    public void testUnexpectedTextIsShownOnlyWhenItLooksLikeACode() {
        String longest = String.join("", Collections.nCopies(45, "z"));
        String[][] texts = {
                // text, what the errors show of it
                {"extra_9", "extra_9"},
                {longest, longest},
                {longest + 'z', "a text of 46 characters, not shown"},
                {"Extra", "a text of 5 characters, not shown"},
                {"ex-tra", "a text of 6 characters, not shown"},
                {"ex/tra", "a text of 6 characters, not shown"},
                {"ex:tra", "a text of 6 characters, not shown"},
                {"ex`tra", "a text of 6 characters, not shown"},
                {"ex{tra", "a text of 6 characters, not shown"},
                {"ex tra", "a text of 6 characters, not shown"},
                {"extr\u00e4", "a text of 5 characters, not shown"},
        };
        for (String[] row : texts) {
            assertProtocolError("ctx contains unexpected field: " + row[1], ManagedProtocolException.Kind.UNEXPECTED_FIELD, () ->
                    StrictMc1Json.requireExactKeys(Collections.singletonMap(row[0], "1"), "ctx"));
            assertProtocolError("duplicate JSON object key: " + row[1], ManagedProtocolException.Kind.DUPLICATE_JSON_KEY, () ->
                    StrictMc1Json.parseObject(("{\"" + row[0] + "\":1,\"" + row[0] + "\":2}").getBytes(StandardCharsets.UTF_8), 1024));
        }
        assertProtocolError("JSON integer out of signed 64-bit range", ManagedProtocolException.Kind.INVALID_JSON, () ->
                StrictMc1Json.parseObject("{\"x\":9223372036854775808}".getBytes(StandardCharsets.UTF_8), 1024));
        assertProtocolError("qwp_origin is not a valid URI", ManagedProtocolException.Kind.BINDING_INVALID, () ->
                sampleBinding(1L, 1L, 1L, 1L, "wss://qdb-a.internal:9000/%"));
    }

    private static void assertProtocolError(String expected, ManagedProtocolException.Kind kind, Runnable fn) {
        try {
            fn.run();
            Assert.fail("expected ManagedProtocolException(" + kind + ")");
        } catch (ManagedProtocolException e) {
            Assert.assertEquals(expected, e.getMessage());
            Assert.assertEquals(expected, kind, e.getKind());
            // The JDK's errors quote the text.
            Assert.assertNull(expected, e.getCause());
        }
    }

    private static void assertProtocolKind(ManagedProtocolException.Kind expected, Runnable fn) {
        try {
            fn.run();
            Assert.fail("expected ManagedProtocolException(" + expected + ")");
        } catch (ManagedProtocolException e) {
            Assert.assertEquals(expected, e.getKind());
        }
    }

    private static ManagedBinding sampleBinding(long epoch, long order, long gen, long epRev, String origin) {
        return new ManagedBinding(
                new ManagedScope(AUTH_ID, "prod", "sha256:" + DIGEST_AA),
                DB_ID,
                new ManagedIntentRef("init-1", DIGEST_BB),
                epoch,
                new ManagedGrantRef("init-1", order, new ManagedIncarnation(NODE_ID, gen)),
                epRev,
                origin,
                "qdb-a.internal"
        );
    }
}
