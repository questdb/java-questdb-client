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

package io.questdb.client.test.std;

import io.questdb.client.std.Numbers;
import io.questdb.client.std.NumericException;
import io.questdb.client.std.Rnd;
import io.questdb.client.std.str.StringSink;
import io.questdb.client.std.str.Utf8Sequence;
import io.questdb.client.std.str.Utf8StringSink;
import io.questdb.client.test.tools.TestUtils;
import org.junit.Assert;
import org.junit.Assume;
import org.junit.Before;
import org.junit.Test;

import java.math.BigDecimal;
import java.math.MathContext;
import java.math.RoundingMode;

import static io.questdb.client.std.Numbers.ceilPow2;
import static org.junit.Assert.assertEquals;

public class NumbersTest {
    private final StringSink sink = new StringSink();
    private final Utf8StringSink utf8Sink = new Utf8StringSink();
    private Rnd rnd;

    @Test(expected = NumericException.class)
    public void parseExplicitDouble2() {
        Numbers.parseDouble("1234dx");
    }

    @Test
    public void parseExplicitLong() {
        assertEquals(10000L, Numbers.parseLong("10000L"));
    }

    @Test(expected = NumericException.class)
    public void parseExplicitLong2() {
        Numbers.parseLong("10000LL");
    }

    @Before
    public void setUp() {
        rnd = new Rnd();
        sink.clear();
    }

    @Test
    public void testCeilPow2() {
        assertEquals(16, ceilPow2(15));
        assertEquals(16, ceilPow2(16));
        assertEquals(32, ceilPow2(17));
    }

    @Test(expected = NumericException.class)
    public void testEmptyDouble() {
        Numbers.parseDouble("D");
    }

    @Test(expected = NumericException.class)
    public void testEmptyLong() {
        Numbers.parseLong("L");
    }

    @Test
    public void testFormatByte() {
        for (int i = 0; i < 1000; i++) {
            byte n = (byte) rnd.nextInt();

            sink.clear();
            Numbers.append(sink, n);
            assertEquals(Byte.toString(n), sink.toString());
        }
    }

    @Test
    public void testFormatChar() {
        for (int i = 0; i < 1000; i++) {
            char n = (char) rnd.nextInt();

            sink.clear();
            Numbers.append(sink, n);
            assertEquals(Integer.toString(n), sink.toString());
        }
    }

    @Test
    public void testFormatDouble2() {
        sink.clear();
        Numbers.append(sink, 0.8998893432);
        TestUtils.assertEquals("0.8998893432", sink);
    }

    @Test
    public void testFormatDoubleExp() {
        sink.clear();
        Numbers.append(sink, 112333.989922222);
        TestUtils.assertEquals("112333.989922222", sink);
    }

    @Test
    public void testFormatDoubleExp10() {
        sink.clear();
        Numbers.append(sink, 1.23E3);
        TestUtils.assertEquals("1230.0", sink);
    }

    @Test
    public void testFormatDoubleExp100() {
        sink.clear();
        Numbers.append(sink, 1.23E105);
        TestUtils.assertEquals("1.23E105", sink);
    }

    @Test
    public void testFormatDoubleExpNeg() {
        sink.clear();
        Numbers.append(sink, -8892.88001);
        TestUtils.assertEquals("-8892.88001", sink);
    }

    @Test
    public void testFormatDoubleFast() {
        sink.clear();
        Numbers.append(sink, -5.9522650387500933e18);
        // Shortest form that still reads back to the same double. The previous
        // formatter emitted a 17th digit ("...0933E18"); both parse to
        // -0x1.4a6ac610aeb44p62, and Double.toString agrees with this one.
        TestUtils.assertEquals("-5.952265038750093E18", sink);
    }

    @Test
    public void testFormatDoubleFastInteractive() {
        sink.clear();
        Numbers.append(sink, 0.872989018674569);
        TestUtils.assertEquals("0.872989018674569", sink);
    }

    @Test
    public void testFormatDoubleHugeZero() {
        sink.clear();
        Numbers.append(sink, -0.000000000000001);
        TestUtils.assertEquals("-1.0E-15", sink);
    }

    @Test
    public void testFormatDoubleInt() {
        sink.clear();
        Numbers.append(sink, 44556d);
        TestUtils.assertEquals("44556.0", sink);
    }

    @Test
    public void testFormatDoubleLargeExp() {
        sink.clear();
        Numbers.append(sink, 1123338789079878978979879d);
        TestUtils.assertEquals("1.123338789079879E24", sink);
    }

    @Test
    public void testFormatDoubleNegZero() {
        sink.clear();
        Numbers.append(sink, -0d);
        TestUtils.assertEquals("-0.0", sink);
    }

    @Test
    public void testFormatDoubleNoExponent() {
        sink.clear();
        Numbers.append(sink, 0.2213323334);
        TestUtils.assertEquals("0.2213323334", sink);
    }

    @Test
    public void testFormatDoubleNoExponentNeg() {
        sink.clear();
        Numbers.append(sink, -0.2213323334);
        TestUtils.assertEquals("-0.2213323334", sink);
    }

    @Test
    public void testFormatDoubleRound() {
        sink.clear();
        Numbers.append(sink, 4455630333333333333333334444d);
        TestUtils.assertEquals("4.4556303333333335E27", sink);
    }

    @Test
    public void testFormatDoubleRoundTrip() {
        for (int i = 0; i < 100_000; i++) {
            long bits = rnd.nextLong();
            double value = Double.longBitsToDouble(bits);
            if (Double.isNaN(value) || Double.isInfinite(value)) {
                continue;
            }
            sink.clear();
            utf8Sink.clear();
            Numbers.append(sink, value);
            Numbers.append(utf8Sink, value);
            TestUtils.assertEquals(sink, utf8Sink);
            assertEquals(bits, Double.doubleToRawLongBits(Double.parseDouble(sink.toString())));
        }
    }

    @Test
    public void testFormatDoubleScale() {
        assertFormatDouble("450.31", 450.31, Numbers.MAX_DOUBLE_SCALE);
        assertFormatDouble("120.25", 120.25, Numbers.MAX_DOUBLE_SCALE);
        assertFormatDouble("123.4", 123.456, 0);
        assertFormatDouble("123.4", 123.456, -1);
        assertFormatDouble("123.45", 123.456, 2);
        assertFormatDouble("123.456", 123.456, 3);
        assertFormatDouble("0.0", 0.001234, 1);
        assertFormatDouble("0.00", 0.001234, 2);
        assertFormatDouble("0.0", 0.001234, Integer.MIN_VALUE);
        assertFormatDouble("0.001", 0.001234, 3);
        assertFormatDouble("-0.0012", -0.001234, 4);
        assertFormatDouble("1234000.0", 1234000.0, 1);
        // Scientific notation is not truncated by scale.
        assertFormatDouble("1.23456789E7", 12345678.9, 1);
        assertFormatDouble("1.234E-4", 0.0001234, 1);
        // High-precision leading-zero values truncated to zero significant digits (digitsToWrite == 0).
        assertFormatDouble("0.0", 0.00123456789123456, 1);
        assertFormatDouble("0.00", 0.00123456789123456, 2);
        assertFormatDouble("0.001", 0.00123456789123456, 3);
        assertFormatDouble("-0.00", -0.00123456789123456, 2);
        // decExp == -1 truncated to zero significant digits, and scale <= 0 on short fractions.
        assertFormatDouble("0.0", 0.05, 1);
        assertFormatDouble("0.0", 0.05, 0);
        assertFormatDouble("0.5", 0.5, 0);
        assertFormatDouble("0.5", 0.5, -1);
        assertFormatDouble("1.5", 1.5, 0);
        assertFormatDouble("1.5", 1.5, -1);
        // Truncation across the 9/10 digit decodeDigits split boundary and scale > MAX_DOUBLE_SCALE.
        assertFormatDouble("1.23456789", 1.2345678901234567, 8);
        assertFormatDouble("1.234567890", 1.2345678901234567, 9);
        assertFormatDouble("0.001234567891234567", 0.0012345678912345678, 18);
        assertFormatDouble("1.2345678901234567", 1.2345678901234567, Numbers.MAX_DOUBLE_SCALE + 5);
    }

    @Test
    public void testFormatDoubleWholeNumbers() {
        int[] scales = {-1, 0, 1, 2, Numbers.MAX_DOUBLE_SCALE};
        int[] values = {1, 9, 10, 42, 99, 100, 999, 1000, 9999, 12345, 99999, 100000, 999999, 1000000, 5432100, 9999999};
        for (int scale : scales) {
            assertFormatDouble("0.0", 0.0, scale);
            assertFormatDouble("-0.0", -0.0, scale);
            for (int v : values) {
                String pos = v + ".0";
                String neg = "-" + pos;
                assertFormatDouble(pos, v, scale);
                assertFormatDouble(neg, -v, scale);
            }
            assertFormatDouble("1.0E7", 1e7, scale);
            assertFormatDouble("-1.0E7", -1e7, scale);
        }
    }

    @Test
    public void testFormatDoubleScratchReuse() {
        for (int i = 0; i < 3; i++) {
            assertFormatDouble("1.7976931348623157E308", Double.MAX_VALUE, Numbers.MAX_DOUBLE_SCALE);
            assertFormatDouble("1.0", 1.0, Numbers.MAX_DOUBLE_SCALE);
            assertFormatDouble("1.2345678901234567", 1.2345678901234567, Numbers.MAX_DOUBLE_SCALE);
            assertFormatDouble("0.001", 0.001, Numbers.MAX_DOUBLE_SCALE);
            assertFormatDouble("-0.0", -0.0, Numbers.MAX_DOUBLE_SCALE);
            assertFormatDouble("NaN", Double.NaN, Numbers.MAX_DOUBLE_SCALE);
            assertFormatDouble("Infinity", Double.POSITIVE_INFINITY, Numbers.MAX_DOUBLE_SCALE);
            assertFormatDouble("-Infinity", Double.NEGATIVE_INFINITY, Numbers.MAX_DOUBLE_SCALE);
            assertFormatDouble("450.31", 450.31, Numbers.MAX_DOUBLE_SCALE);
        }
    }

    @Test
    public void testFormatDoubleShortDecimalBoundaries() {
        // Short decimals below 10^7 take an exact path, the rest Ryu; values on
        // either side of each limit of that path.
        assertFormatDouble("3.25", 3.25, Numbers.MAX_DOUBLE_SCALE);
        assertFormatDouble("-42.5", -42.5, Numbers.MAX_DOUBLE_SCALE);
        assertFormatDouble("1200000.0", 1_200_000.0, Numbers.MAX_DOUBLE_SCALE);
        assertFormatDouble("9999999.99999999", 9999999.99999999, Numbers.MAX_DOUBLE_SCALE);
        assertFormatDouble("1.0E7", 1e7, Numbers.MAX_DOUBLE_SCALE);
        assertFormatDouble("1.00000005E7", 10000000.5, Numbers.MAX_DOUBLE_SCALE);
        assertFormatDouble("0.12345678", 0.12345678, Numbers.MAX_DOUBLE_SCALE);
        assertFormatDouble("0.123456789", 0.123456789, Numbers.MAX_DOUBLE_SCALE);
        assertFormatDouble("0.001", 0.001, Numbers.MAX_DOUBLE_SCALE);
        assertFormatDouble("9.99E-4", 0.000999, Numbers.MAX_DOUBLE_SCALE);
        assertFormatDouble("1.0E-8", 1e-8, Numbers.MAX_DOUBLE_SCALE);
        assertFormatDouble("5.0E-9", 5e-9, Numbers.MAX_DOUBLE_SCALE);
        assertFormatDouble("0.30000000000000004", 0.1 + 0.2, Numbers.MAX_DOUBLE_SCALE);
        assertFormatDouble("450.3", 450.31, 1);
        double[] values = {
                Math.nextDown(1e7), Math.nextUp(1e7), Math.nextDown(9999999.99999999), Math.nextUp(9999999.99999999),
                1e-8, Math.nextDown(1e-8), Math.nextUp(1e-8), 5e-9, Math.nextDown(5e-9), Math.nextUp(5e-9),
                Double.MIN_VALUE, Double.MIN_NORMAL, Double.MAX_VALUE, 1.0 / 3, 2.0 / 3, 0.1 + 0.2
        };
        for (double value : values) {
            assertShortestNearest(value);
            assertShortestNearest(-value);
        }
        // Powers of ten and the doubles next to them, where the rounding
        // interval can hold the power of ten itself.
        for (int exp = -12; exp <= 12; exp++) {
            double up = Double.parseDouble("1E" + exp);
            double down = up;
            for (int i = 0; i < 16; i++) {
                assertShortestNearest(up);
                assertShortestNearest(down);
                up = Math.nextUp(up);
                down = Math.nextDown(down);
            }
        }
    }

    @Test
    public void testFormatDoubleShortDecimalsMatchJdk() {
        // From JDK 19 on, Double.toString prints the shortest decimal that rounds
        // to the value, nearest to it (JDK-4511638), in the notation Numbers uses.
        Assume.assumeTrue(javaFeatureVersion() >= 19);
        for (int scale = 0; scale <= 9; scale++) {
            for (int k = 1; k <= 200_000; k++) {
                double value = Double.parseDouble(k + "E-" + scale);
                assertFormatDoubleAsJdk(value);
                assertFormatDoubleAsJdk(-value);
            }
        }
    }

    @Test
    public void testFormatDoubleShortestNearestDecimal() {
        // Decimals k * 10^-scale, the doubles next to them, and random doubles,
        // against the shortest decimal that rounds to the value, computed from
        // its definition. This holds on every JDK, unlike Double.toString.
        for (int scale = 0; scale <= 9; scale++) {
            for (int k = 1; k <= 5_000; k++) {
                double value = Double.parseDouble(k + "E-" + scale);
                assertShortestNearest(value);
                assertShortestNearest(-value);
                assertShortestNearest(Math.nextUp(value));
                assertShortestNearest(Math.nextDown(value));
            }
        }
        Rnd rnd = TestUtils.generateRandom(null);
        for (int i = 0; i < 20_000; i++) {
            // up to 10 significant digits with up to 9 of them fractional, as
            // prices and readings have
            double value = Double.parseDouble((rnd.nextLong() >>> 1) % 10_000_000_000L + "E-" + rnd.nextInt(10));
            assertShortestNearest(value);
            assertShortestNearest(Math.nextUp(value));
            double random = Double.longBitsToDouble(rnd.nextLong());
            if (!Double.isNaN(random) && !Double.isInfinite(random)) {
                assertShortestNearest(random);
            }
            assertShortestNearest((rnd.nextLong() >>> 11) * 0x1.0p-53 * 1e7);
        }
    }

    @Test
    public void testFormatDoubleSlowInteractive() {
        sink.clear();
        Numbers.append(sink, 1.1317400099603851e308);
        TestUtils.assertEquals("1.1317400099603851E308", sink);
    }

    @Test
    public void testFormatDoubleZero() {
        sink.clear();
        Numbers.append(sink, 0d);
        TestUtils.assertEquals("0.0", sink);
    }

    @Test
    public void testFormatDoubleZeroExp() {
        sink.clear();
        Numbers.append(sink, -2.225073858507201E-308);
        TestUtils.assertEquals("-2.225073858507201E-308", sink);
    }

    @Test
    public void testFormatInt() {
        for (int i = 0; i < 1000; i++) {
            int n = rnd.nextInt();
            sink.clear();
            Numbers.append(sink, n);
            assertEquals(Integer.toString(n), sink.toString());
        }
    }

    @Test
    public void testFormatLong() {
        for (int i = 0; i < 1000; i++) {
            long n = rnd.nextLong();
            sink.clear();
            Numbers.append(sink, n);
            assertEquals(Long.toString(n), sink.toString());
        }
    }

    @Test
    public void testFormatShort() {
        for (int i = 0; i < 1000; i++) {
            short n = (short) rnd.nextInt();

            sink.clear();
            Numbers.append(sink, n);
            assertEquals(Short.toString(n), sink.toString());
        }
    }

    @Test
    public void testFormatSpecialDouble() {
        double d = -1.040218505859375E10d;
        Numbers.append(sink, d);
        assertEquals(Double.toString(d), sink.toString());

        sink.clear();
        d = -1.040218505859375E-10d;
        Numbers.append(sink, d);
        assertEquals(Double.toString(d), sink.toString());
    }

    @Test
    public void testHexInt() {
        assertEquals('w', (char) Numbers.parseHexInt("77"));
        assertEquals(0xf0, Numbers.parseHexInt("F0"));
        assertEquals(0xac, Numbers.parseHexInt("ac"));
    }

    @Test
    public void testParseHexLongWrapsOnOverflowAndCallersBoundIt() {
        // Two's-complement, like parseHexInt beside it and the server-side Numbers of the same name, whose
        // Long256 decoding depends on the wrap. io.questdb.client.std is an exported package, so this is a
        // shipped contract and not an internal detail.
        assertEquals(Long.MAX_VALUE, Numbers.parseHexLong("7fffffffffffffff"));
        assertEquals(0L, Numbers.parseHexLong("0"));
        assertEquals(0xacL, Numbers.parseHexLong("ac"));
        // leading zeros carry no magnitude
        assertEquals(1L, Numbers.parseHexLong("000000000000000000001"));
        // range form
        assertEquals(0xf0L, Numbers.parseHexLong("xxF0yy", 2, 4));

        // The wrap itself, in the three shapes that break a length-prefixed format differently. Pinning the
        // VALUES rather than a rejection is the point: a caller that parses a count it did not choose has
        // to bound the digits before it gets here, because none of these is distinguishable afterwards -
        // 10000000000000000 in particular is indistinguishable from a genuine 0.
        assertEquals(Long.MIN_VALUE, Numbers.parseHexLong("8000000000000000")); // negative residue
        assertEquals(0L, Numbers.parseHexLong("10000000000000000"));            // zero residue
        assertEquals(1L, Numbers.parseHexLong("10000000000000001"));            // positive residue
        assertEquals(-1L, Numbers.parseHexLong("ffffffffffffffff"));            // the full-width word

        // an empty sequence is still an error rather than a zero
        assertHexLongRejected("");
    }

    @Test
    public void testIntEdge() {
        Numbers.append(sink, Integer.MAX_VALUE);
        assertEquals(Integer.MAX_VALUE, Numbers.parseInt(sink));
    }

    @Test
    public void testLongToHex() {
        long value = -8372462554923253491L;
        StringSink sink = new StringSink();
        Numbers.appendHex(sink, value, false);
        TestUtils.assertEquals(Long.toHexString(value), sink);
    }

    @Test
    public void testLongToHex2() {
        long value = 0x5374f5fbcef4819L;
        StringSink sink = new StringSink();
        Numbers.appendHex(sink, value, false);
        TestUtils.assertEquals("0" + Long.toHexString(value), sink);
    }

    @Test
    public void testLongToHex3() {
        long value = 0xbfbca5da8f0645L;
        StringSink sink = new StringSink();
        Numbers.appendHex(sink, value, false);
        TestUtils.assertEquals(Long.toHexString(value), sink);
    }

    @Test
    public void testLongToString() {
        Numbers.append(sink, 6103390276L);
        TestUtils.assertEquals("6103390276", sink);
    }

    @Test
    public void testParseDouble() {

        String s9 = "0.33458980809808359835083490580348503845E203";
        assertEquals(Double.parseDouble(s9), Numbers.parseDouble(s9), 0.000000001);

        String s0 = "0.33458980809808359835083490580348503845";
        assertEquals(Double.parseDouble(s0), Numbers.parseDouble(s0), 0.000000001);


        String s1 = "0.45677888912387699";
        assertEquals(Double.parseDouble(s1), Numbers.parseDouble(s1), 0.000000001);

        String s2 = "1.459983E35";
        assertEquals(Double.parseDouble(s2) / 1e35d, Numbers.parseDouble(s2) / 1e35d, 0.00001);


        String s3 = "0.000000023E-30";
        assertEquals(Double.parseDouble(s3), Numbers.parseDouble(s3), 0.000000001);

        String s4 = "0.000000023E-204";
        assertEquals(Double.parseDouble(s4), Numbers.parseDouble(s4), 0.000000001);

        String s5 = "0.0000E-204";
        assertEquals(Double.parseDouble(s5), Numbers.parseDouble(s5), 0.000000001);

        String s6 = "200E2";
        assertEquals(Double.parseDouble(s6), Numbers.parseDouble(s6), 0.000000001);

        String s7 = "NaN";
        assertEquals(Double.parseDouble(s7), Numbers.parseDouble(s7), 0.000000001);

        String s8 = "-Infinity";
        assertEquals(Double.parseDouble(s8), Numbers.parseDouble(s8), 0.000000001);

        String s10 = "2E+2";
        assertEquals(Double.parseDouble(s10), Numbers.parseDouble(s10), 0.000000001);

        String s11 = "2E+02";
        assertEquals(Double.parseDouble(s11), Numbers.parseDouble(s11), 0.000000001);

    }

    @Test
    public void testParseDoubleCloseToZero() {
        String s1 = "0.123456789";
        assertEquals(Double.parseDouble(s1), Numbers.parseDouble(s1), 0.000000001);

        String s2 = "0.12345678901234567890123456789E12";
        assertEquals(Double.parseDouble(s2), Numbers.parseDouble(s2), 0.000000001);
    }

    @Test
    public void testParseDoubleIntegerLargerThanLongMaxValue() {
        String s1 = "9223372036854775808";
        assertEquals(Double.parseDouble(s1), Numbers.parseDouble(s1), 0.000000001);

        String s2 = "9223372036854775808123";
        assertEquals(Double.parseDouble(s2), Numbers.parseDouble(s2), 0.000000001);

        String s3 = "92233720368547758081239223372036854775808123";
        assertEquals(Double.parseDouble(s3), Numbers.parseDouble(s3), 0.000000001);

        String s4 = "9223372036854775808123922337203685477580812392233720368547758081239223372036854775808123";
        assertEquals(Double.parseDouble(s4), Numbers.parseDouble(s4), 0.000000001);
    }

    @Test
    public void testParseDoubleLargerThanLongMaxValue() throws NumericException {
        String s1 = "9223372036854775808.0123456789";
        assertEquals(Double.parseDouble(s1), Numbers.parseDouble(s1), 0.000000001);

        String s2 = "9223372036854775808.0123456789";
        assertEquals(Double.parseDouble(s2), Numbers.parseDouble(s2), 0.000000001);

        String s3 = "9223372036854775808123.0123456789";
        assertEquals(Double.parseDouble(s3), Numbers.parseDouble(s3), 0.000000001);

        String s4 = "92233720368547758081239223372036854775808123.01239223372036854775808123";
        assertEquals(Double.parseDouble(s4), Numbers.parseDouble(s4), 0.000000001);
    }

    @Test
    public void testParseDoubleNegativeZero() throws NumericException {
        double actual = Numbers.parseDouble("-0.0");

        //check it's zero at all
        assertEquals(0, actual, 0.0);

        //check it's *negative* zero
        double res = 1 / actual;
        assertEquals(Double.NEGATIVE_INFINITY, res, 0.0);
    }

    @Test
    public void testParseDoubleWithManyLeadingZeros() {
        String s1 = "000000.000000000033458980809808359835083490580348503845";
        assertEquals(Double.parseDouble(s1), Numbers.parseDouble(s1), 0.000000001);

        String s2 = "000000.00000000003345898080E25";
        assertEquals(Double.parseDouble(s2), Numbers.parseDouble(s2), 0.000000001);
    }

    @Test
    public void testParseExplicitDouble() {
        assertEquals(1234.123d, Numbers.parseDouble("1234.123d"), 0.000001);
    }

    @Test
    public void testParseGeoHashBase32() throws NumericException {
        // 1 char = 5 bits. "u" is the 27th letter in QuestDB's base32 alphabet
        // (after 0..9 + b c d e f g h j k m n p q r s t u): 26 -> 11010.
        assertEquals(0b11010L, Numbers.parseGeoHashBase32("u"));
        // 7 chars = 35 bits. "s24se0g" is the canonical example used in the
        // server-side e2e tests; the long form encodes the chars verbatim.
        assertEquals(0b11000_00010_00100_11000_01101_00000_01111L,
                Numbers.parseGeoHashBase32("s24se0g"));
        // Case insensitivity.
        assertEquals(Numbers.parseGeoHashBase32("u33d8"), Numbers.parseGeoHashBase32("U33D8"));
        // Two characters that differ only by case yield identical bits.
        assertEquals(Numbers.parseGeoHashBase32("z"), Numbers.parseGeoHashBase32("Z"));
    }

    @Test
    public void testParseGeoHashBase32_explicitBounds() throws NumericException {
        // Bounds form decodes a substring without allocating.
        assertEquals(Numbers.parseGeoHashBase32("u33d8"),
                Numbers.parseGeoHashBase32("XXu33d8YY", 2, 7));
    }

    @Test(expected = NumericException.class)
    public void testParseGeoHashBase32_invalidChar_a() throws NumericException {
        // 'a' is reserved in the geohash base32 alphabet.
        Numbers.parseGeoHashBase32("ua");
    }

    @Test(expected = NumericException.class)
    public void testParseGeoHashBase32_invalidChar_i() throws NumericException {
        Numbers.parseGeoHashBase32("ui");
    }

    @Test(expected = NumericException.class)
    public void testParseGeoHashBase32_invalidChar_punct() throws NumericException {
        Numbers.parseGeoHashBase32("u!");
    }

    @Test(expected = NumericException.class)
    public void testParseGeoHashBase32_null() throws NumericException {
        Numbers.parseGeoHashBase32(null);
    }

    @Test(expected = NumericException.class)
    public void testParseGeoHashBase32_empty() throws NumericException {
        Numbers.parseGeoHashBase32("");
    }

    @Test(expected = NumericException.class)
    public void testParseGeoHashBase32_tooLong() throws NumericException {
        // 13 chars -> 65 bits exceeds the 60-bit geohash cap.
        Numbers.parseGeoHashBase32("0123456789bcd");
    }

    @Test
    public void testParseIPv4() {
        assertEquals(84413540, Numbers.parseIPv4("5.8.12.100"));
        assertEquals(204327201, Numbers.parseIPv4("12.45.201.33"));
    }

    @Test
    public void testParseIPv42() {
        assertEquals(0, Numbers.parseIPv4(null));
        assertEquals(0, Numbers.parseIPv4("null"));
    }

    @Test(expected = NumericException.class)
    public void testParseIPv4Empty() {
        Numbers.parseIPv4("");
    }

    @Test
    public void testParseIPv4LeadingAndTrailingDots() {
        assertEquals("1.2.3.4", TestUtils.ipv4ToString(Numbers.parseIPv4(".....1.2.3.4......")));
    }

    @Test
    public void testParseIPv4LeadingAndTrailingDots2() {
        assertEquals("1.2.3.4", TestUtils.ipv4ToString(Numbers.parseIPv4(".1.2.3.4.")));
    }

    @Test
    public void testParseIPv4LeadingDots() {
        assertEquals("1.2.3.4", TestUtils.ipv4ToString(Numbers.parseIPv4(".....1.2.3.4")));
    }

    @Test
    public void testParseIPv4LeadingDots2() {
        assertEquals("1.2.3.4", TestUtils.ipv4ToString(Numbers.parseIPv4(".1.2.3.4")));
    }

    @Test(expected = NumericException.class)
    public void testParseIPv4LeadingDots3() {
        Numbers.parseIPv4("...a.1.2.3.4");
    }

    @Test(expected = NumericException.class)
    public void testParseIPv4OnlyDots() {
        Numbers.parseIPv4("....");
    }

    @Test(expected = NumericException.class)
    public void testParseIPv4SingleDot() {
        Numbers.parseIPv4(".");
    }

    @Test(expected = NumericException.class)
    public void testParseIPv4MiddleDots() {
        Numbers.parseIPv4("1..2..3..4");
    }

    @Test(expected = NumericException.class)
    public void testParseIPv4Overflow1() {
        String i1 = "256.256.256.256";
        Numbers.parseIPv4(i1);
    }

    @Test(expected = NumericException.class)
    public void testParseIPv4Overflow2() {
        String i1 = "255.255.255.256";
        Numbers.parseIPv4(i1);
    }

    @Test(expected = NumericException.class)
    public void testParseIPv4Overflow3() {
        Numbers.parseIPv4("12.1.3500.2");
    }

    @Test(expected = NumericException.class)
    public void testParseIPv4SignOnly() {
        Numbers.parseIPv4("-");
    }

    @Test
    public void testParseIPv4TrailingDots() {
        assertEquals("1.2.3.4", TestUtils.ipv4ToString(Numbers.parseIPv4("1.2.3.4......")));
    }

    @Test
    public void testParseIPv4TrailingDots2() {
        assertEquals("1.2.3.4", TestUtils.ipv4ToString(Numbers.parseIPv4("1.2.3.4.")));
    }

    @Test(expected = NumericException.class)
    public void testParseIPv4TrailingDots3() {
        Numbers.parseIPv4("1.2.3.4...a.");
    }

    @Test(expected = NumericException.class)
    public void testParseIPv4WrongChars() {
        Numbers.parseIPv4("1.2.3.ab");
    }

    @Test
    public void testParseIPv4_0() {
        assertEquals(84413540, Numbers.parseIPv4_0("5.8.12.100", 0, 10));
        assertEquals(204327201, Numbers.parseIPv4_0("12.45.201.33", 0, 12));
    }

    @Test(expected = NumericException.class)
    public void testParseIPv4_0Empty() {
        Numbers.parseIPv4_0("", 0, 0);
    }

    @Test(expected = NumericException.class)
    public void testParseIPv4_0Null() {
        Numbers.parseIPv4_0(null, 0, 0);
    }

    @Test(expected = NumericException.class)
    public void testParseIPv4_0Overflow1() {
        String i1 = "256.256.256.256";
        Numbers.parseIPv4_0(i1, 0, 15);
    }

    @Test(expected = NumericException.class)
    public void testParseIPv4_0Overflow2() {
        String i1 = "255.255.255.256";
        Numbers.parseIPv4_0(i1, 0, 15);
    }

    @Test(expected = NumericException.class)
    public void testParseIPv4_0Overflow3() {
        Numbers.parseIPv4_0("12.1.3500.2", 0, 11);
    }

    @Test(expected = NumericException.class)
    public void testParseIPv4_0SignOnly() {
        Numbers.parseIPv4_0("-", 0, 1);
    }

    @Test(expected = NumericException.class)
    public void testParseIPv4_0WrongChars() {
        Numbers.parseIPv4_0("1.2.3.ab", 0, 8);
    }

    @Test(expected = NumericException.class)
    public void testParseIPv4_0WrongCount() {
        Numbers.parseIPv4_0("5.6", 0, 3);
    }

    @Test
    public void testParseInt() {
        assertEquals(567963, Numbers.parseInt("567963"));
        assertEquals(-23346346, Numbers.parseInt("-23346346"));
    }

    @Test(expected = NumericException.class)
    public void testParseIntEmpty() {
        Numbers.parseInt("");
    }

    @Test(expected = NumericException.class)
    public void testParseIntNull() {
        Numbers.parseInt(null);
    }

    @Test(expected = NumericException.class)
    public void testParseIntOverflow1() {
        String i1 = "12345566787";
        Numbers.parseInt(i1);
    }

    @Test(expected = NumericException.class)
    public void testParseIntOverflow2() {
        Numbers.parseInt("2147483648");
    }

    @Test(expected = NumericException.class)
    public void testParseIntOverflow3() {
        Numbers.parseInt("5000000000");
    }

    @Test(expected = NumericException.class)
    public void testParseIntSignOnly() {
        Numbers.parseInt("-");
    }

    @Test(expected = NumericException.class)
    public void testParseIntWrongChars() {
        Numbers.parseInt("123ab");
    }

    @Test(expected = NumericException.class)
    public void testParseLongEmpty() {
        Numbers.parseLong("");
    }

    @Test(expected = NumericException.class)
    public void testParseLongNullCharSequence() {
        Numbers.parseLong((CharSequence) null);
    }

    @Test(expected = NumericException.class)
    public void testParseLongNullUtf8Sequence() {
        Numbers.parseLong((Utf8Sequence) null);
    }

    @Test(expected = NumericException.class)
    public void testParseLongOverflow1() {
        String i1 = "1234556678723234234234234234234";
        Numbers.parseLong(i1);
    }

    @Test(expected = NumericException.class)
    public void testParseLongOverflow2() {
        Numbers.parseLong("9223372036854775808");
    }

    @Test(expected = NumericException.class)
    public void testParseLongSignOnly() {
        Numbers.parseLong("-");
    }

    @Test
    public void testParseLongUnderscore() throws NumericException {
        assertEquals(123_000, Numbers.parseLong("123_000"));
        assertEquals(123_343_123, Numbers.parseLong("123_343_123"));
        assertParseLongException("_889");
        assertParseLongException("__8289");
        assertParseLongException("8289_");
        assertParseLongException("8289__");
        assertParseLongException("82__89");
    }

    @Test(expected = NumericException.class)
    public void testParseLongWrongChars() {
        Numbers.parseLong("123ab");
    }

    @Test(expected = NumericException.class)
    public void testParseWrongHexInt() {
        Numbers.parseHexInt("0N");
    }

    @Test(expected = NumericException.class)
    public void testParseWrongNan() {
        Numbers.parseDouble("NaN1");
    }

    private void assertFormatDouble(String expected, double value, int scale) {
        sink.clear();
        utf8Sink.clear();
        Numbers.append(sink, value, scale);
        Numbers.append(utf8Sink, value, scale);
        TestUtils.assertEquals(expected, sink);
        TestUtils.assertEquals(expected, utf8Sink);
    }

    private void assertFormatDoubleAsJdk(double value) {
        sink.clear();
        Numbers.append(sink, value);
        String expected = Double.toString(value);
        if (!expected.contentEquals(sink)) {
            Assert.fail("value bits " + Double.doubleToRawLongBits(value) + ": expected " + expected + ", got " + sink);
        }
    }

    @Test
    public void testAppendDoubleLargeRoundAndBoundaryValues() {
        double[] values = {
                1e7, 1e10, 1e12, 1.5e15, 6.49e14, 9e15,
                1.0e16, 6.49e16, 1.5e17, 1.730592031e18, 1.0e18,
                5_000_000_003_000_000_512.0, // even mantissa with exact round vm
                1.5e20, 1.0e22, 6.49e21, 1.5e100, 1.0e-50
        };
        for (double base : values) {
            long bits = Double.doubleToRawLongBits(base);
            for (int delta = -4; delta <= 4; delta++) {
                double v = Double.longBitsToDouble(bits + delta);
                assertShortestNearest(v);
                assertShortestNearest(-v);
            }
        }
        for (int exp = 52; exp <= 64; exp++) {
            long bits = Double.doubleToRawLongBits(Math.scalb(1.0, exp));
            for (int delta = -4; delta <= 4; delta++) {
                double v = Double.longBitsToDouble(bits + delta);
                assertShortestNearest(v);
                assertShortestNearest(-v);
            }
        }
    }

    private void assertShortestNearest(double value) {
        sink.clear();
        Numbers.append(sink, value);
        BigDecimal expected = shortestNearest(Math.abs(value));
        BigDecimal actual = new BigDecimal(sink.toString()).abs();
        if (expected.compareTo(actual) != 0) {
            Assert.fail("value bits " + Double.doubleToRawLongBits(value) + ": expected digits of "
                    + expected.stripTrailingZeros().toPlainString() + ", got " + sink);
        }
        Assert.assertEquals(value, Double.parseDouble(sink.toString()), 0.0);
    }

    private static void assertParseLongException(String input) {
        try {
            Numbers.parseLong(input);
            Assert.fail();
        } catch (NumericException ignore) {
        }
    }

    private static void assertHexLongRejected(String hex) {
        try {
            long parsed = Numbers.parseHexLong(hex);
            Assert.fail("expected [" + hex + "] to be rejected, got " + parsed);
        } catch (NumericException expected) {
        }
    }

    private static boolean isCloser(BigDecimal candidate, BigDecimal best, BigDecimal exact) {
        int cmp = candidate.subtract(exact).abs().compareTo(best.subtract(exact).abs());
        return cmp < 0 || (cmp == 0 && !candidate.unscaledValue().testBit(0));
    }

    private static int javaFeatureVersion() {
        String version = System.getProperty("java.specification.version");
        return version.startsWith("1.") ? Integer.parseInt(version.substring(2)) : Integer.parseInt(version);
    }

    /**
     * The shortest decimal that rounds to {@code value}, nearest to it among
     * those, ties to an even last digit, as Ryu defines its result. The interval
     * of decimals that round to {@code value} keeps its bounds when the
     * significand is even, as round-half-even does.
     */
    private static BigDecimal shortestNearest(double value) {
        BigDecimal exact = new BigDecimal(value);
        BigDecimal half = BigDecimal.valueOf(5, 1);
        BigDecimal lo = exact.add(new BigDecimal(Math.nextDown(value))).multiply(half);
        // Above Double.MAX_VALUE the next double is infinite; the interval ends
        // where the gap to it would.
        BigDecimal hi = Double.isInfinite(Math.nextUp(value))
                ? exact.add(exact.subtract(new BigDecimal(Math.nextDown(value))).multiply(half))
                : exact.add(new BigDecimal(Math.nextUp(value))).multiply(half);
        boolean isBoundIncluded = (Double.doubleToRawLongBits(value) & 1) == 0;
        for (int digits = 1; digits <= 17; digits++) {
            BigDecimal nearest = exact.round(new MathContext(digits, RoundingMode.HALF_EVEN));
            BigDecimal unit = nearest.ulp();
            BigDecimal best = null;
            // At a power of two the interval is narrower below the value, so the
            // nearest candidate can fall outside while its neighbor is inside.
            for (BigDecimal candidate : new BigDecimal[]{nearest.subtract(unit), nearest, nearest.add(unit)}) {
                int cmpLo = candidate.compareTo(lo);
                int cmpHi = candidate.compareTo(hi);
                boolean isInside = isBoundIncluded ? cmpLo >= 0 && cmpHi <= 0 : cmpLo > 0 && cmpHi < 0;
                if (isInside && (best == null || isCloser(candidate, best, exact))) {
                    best = candidate;
                }
            }
            if (best != null) {
                return best;
            }
        }
        throw new AssertionError("no decimal of up to 17 digits rounds to " + value);
    }
}
