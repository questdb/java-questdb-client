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

import io.questdb.client.std.Decimal128;
import io.questdb.client.std.Decimal256;
import io.questdb.client.std.Decimal64;
import io.questdb.client.std.DecimalParser;
import io.questdb.client.std.Numbers;
import io.questdb.client.std.NumericException;
import io.questdb.client.std.Rnd;
import io.questdb.client.std.str.Sinkable;
import io.questdb.client.std.str.StringSink;
import org.junit.Assert;
import org.junit.Test;
import org.junit.function.ThrowingRunnable;

public class NumbersDoubleToDecimalTest {
    public static final int DOUBLE_GENERATOR_COUNT = 9;
    private static final int[][] DECIMAL_TYPES = {
            {2, 1},    // DECIMAL8
            {4, 2},    // DECIMAL16
            {9, 3},    // DECIMAL32
            {18, 6},   // DECIMAL64
            {18, 0},   // DECIMAL64 scale 0
            {18, 17},  // DECIMAL64 high scale
            {18, 18},  // DECIMAL64 max scale
            {38, 10},  // DECIMAL128
            {38, 38},  // DECIMAL128 max scale
            {76, 20},  // DECIMAL256
            {76, 76},  // DECIMAL256 max scale
    };
    private final StringSink ss = new StringSink();

    public static double generateDouble(Rnd rnd, int generator, int scale, boolean allowNonFinite) {
        boolean neg = rnd.nextBoolean();
        double v;
        switch (generator) {
            case 0: // Short decimal (< 1e7, up to 8 frac digits)
                int fracDigits = rnd.nextInt(9);
                long denom = Numbers.pow10[fracDigits];
                v = nextBoundedLong(rnd, 10_000_000L * denom) / (double) denom;
                break;
            case 1: // Large decimal (>= 1e7 with fractional part)
                int f = 1 + rnd.nextInt(8);
                long d = Numbers.pow10[f];
                long whole = 10_000_000L + nextBoundedLong(rnd, 1_000_000_000L);
                v = whole + (nextBoundedLong(rnd, d) / (double) d);
                break;
            case 2: // Exact integers across [0, 2^53)
                v = (double) (rnd.nextLong() & ((1L << 53) - 1));
                break;
            case 3: // Near 2^51 / 10^scale boundary
                int s = Math.min(scale, 18);
                double base = 0x1.0p51 / Numbers.pow10[s];
                int ulpOffset = rnd.nextInt(21) - 10;
                v = base;
                for (int k = 0; k < Math.abs(ulpOffset); k++) {
                    v = ulpOffset < 0 ? Math.nextDown(v) : Math.nextUp(v);
                }
                break;
            case 4: // Powers of 10 with random mantissa
                int exp10 = rnd.nextInt(160) - 80;
                long sig = 1 + nextBoundedLong(rnd, 100_000_000_000_000L);
                v = Double.parseDouble(sig + "e" + exp10);
                break;
            case 5: // Powers of 2
                int exp2 = rnd.nextInt(200) - 100;
                double frac = (rnd.nextLong() >>> 11) * 0x1.0p-53;
                v = Math.scalb(1.0 + frac, exp2);
                break;
            case 6: // Widened floats
                float fv = Float.intBitsToFloat(rnd.nextInt());
                return (allowNonFinite || Float.isFinite(fv)) ? (double) fv : 0.0;
            case 7: // Tiny, subnormal, extreme, and (optionally) non-finite values
                int pick = rnd.nextInt(allowNonFinite ? 9 : 6);
                if (pick == 0) {
                    v = Double.longBitsToDouble(1L + (rnd.nextLong() & ((1L << 52) - 1)));
                } else if (pick == 1) {
                    v = Double.MIN_NORMAL * (1 + rnd.nextInt(100));
                } else if (pick == 2) {
                    v = Double.MAX_VALUE / (1 + rnd.nextInt(100));
                } else if (pick == 3) {
                    v = 0.0;
                } else if (pick == 4) {
                    v = Double.parseDouble("1e-" + (1 + rnd.nextInt(80)));
                } else if (pick == 5) {
                    v = Double.parseDouble("1e" + (1 + rnd.nextInt(80)));
                } else if (pick == 6) {
                    return Double.NaN;
                } else if (pick == 7) {
                    return Double.POSITIVE_INFINITY;
                } else {
                    return Double.NEGATIVE_INFINITY;
                }
                break;
            default: // Random IEEE 754 bits
                v = Double.longBitsToDouble(rnd.nextLong());
                return (allowNonFinite || Double.isFinite(v)) ? v : 0.0;
        }
        return neg ? -v : v;
    }

    @Test
    public void testBasicNegativeValues() throws NumericException {
        assertTarget64(-67.89, 5, 2, true, "-67.89");
        assertTarget64(-67.89, 5, 2, false, "-67.89");
        assertTarget64(-1.0, 3, 2, false, "-1.00");
        assertTarget64(-0.5, 3, 2, false, "-0.50");
        assertTarget64(-100.0, 5, 2, false, "-100.00");
        assertTarget64(-42.42, 4, 2, false, "-42.42");
        assertTarget64(-12345678.123456, 18, 6, false, "-12345678.123456");
    }

    @Test
    public void testBasicPositiveValues() throws NumericException {
        assertTarget64(123.45, 5, 2, false, "123.45");
        assertTarget64(123.456, 18, 6, false, "123.456000");
        assertTarget64(12345678.123456, 18, 6, false, "12345678.123456");
        assertTarget64(99_999_999_999_999_980.0, 18, 1, false, "99999999999999980.0");
        assertTarget64(1.0, 3, 2, false, "1.00");
        assertTarget64(9.9, 3, 1, false, "9.9");
        assertTarget64(100.0, 5, 2, false, "100.00");
        assertTarget64(42.0, 4, 2, false, "42.00");
        assertTarget64(0.5, 3, 2, false, "0.50");
        assertTarget64(0.1, 3, 2, false, "0.10");
        assertTarget64(0.2, 3, 2, false, "0.20");
        assertTarget64(0.3, 3, 2, false, "0.30");
    }

    @Test
    public void testBoundaryAroundFastPathThreshold() {
        Decimal64 d64 = new Decimal64();
        Decimal128 d128 = new Decimal128();
        Decimal256 d256 = new Decimal256();
        Decimal256 ref = new Decimal256();

        for (int scale = 0; scale <= 18; scale++) {
            double pow10 = Numbers.pow10[scale];
            double boundary = 0x1.0p51 / pow10;
            double halfStep = 0.5 / pow10;
            double[] candidates = {
                    Math.nextDown(Math.nextDown(boundary)),
                    Math.nextDown(boundary),
                    boundary,
                    Math.nextUp(boundary),
                    Math.nextUp(Math.nextUp(boundary)),
                    -boundary,
                    -Math.nextDown(boundary),
                    -Math.nextUp(boundary),
                    Math.nextDown(halfStep),
                    halfStep,
                    Math.nextUp(halfStep),
                    1.0 / pow10,
                    Math.nextDown(1.0 / pow10),
                    Math.nextUp(1.0 / pow10),
                    9_999_999.999999998,
                    9_999_999.99999999,
                    10_000_000.0,
                    9_007_199_254_740_991.0,
                    9_007_199_254_740_992.0,
                    9_007_199_254_740_994.0,
                    0.9999999999999998,
                    1.0000000000000002,
                    0.49999999999999994 / pow10,
            };
            for (double v : candidates) {
                assertMatchesReference(v, 18, scale, false, d64, d128, d256, ref);
                assertMatchesReference(v, 18, scale, true, d64, d128, d256, ref);
            }
        }
    }

    @Test
    public void testDecimal128And256Targets() throws NumericException {
        Decimal128 d128 = new Decimal128();
        Numbers.doubleToDecimal(123.45, d128, 25, 2, false);
        assertSink(d128, "123.45");

        Numbers.doubleToDecimal(-789.012, d128, 25, 4, false);
        assertSink(d128, "-789.0120");

        Numbers.doubleToDecimal(1.0, d128, 25, 10, false);
        assertSink(d128, "1.0000000000");

        Numbers.doubleToDecimal(0.0, d128, 25, 5, false);
        assertSink(d128, "0.00000");

        Numbers.doubleToDecimal(1e23, d128, 24, 0, false);
        assertSink(d128, "100000000000000000000000");

        Numbers.doubleToDecimal(1e-38, d128, 38, 38, false);
        assertSink(d128, "0.00000000000000000000000000000000000001");

        Decimal256 d256 = new Decimal256();
        Numbers.doubleToDecimal(123.45, d256, 55, 2, false);
        assertSink(d256, "123.45");

        Numbers.doubleToDecimal(42.0, d256, 55, 20, false);
        assertSink(d256, "42.00000000000000000000");

        Numbers.doubleToDecimal(-999.999, d256, 55, 5, false);
        assertSink(d256, "-999.99900");

        Numbers.doubleToDecimal(0.0, d256, 55, 10, false);
        assertSink(d256, "0.0000000000");

        Numbers.doubleToDecimal(1e-76, d256, 76, 76, false);
        assertSink(d256, "0.0000000000000000000000000000000000000000000000000000000000000000000000000001");

        Numbers.doubleToDecimal((double) Float.MAX_VALUE, d256, 76, 0, false);
        assertSink(d256, "340282346638528860000000000000000000000");

        Numbers.doubleToDecimal((double) Float.MIN_VALUE, d256, 60, 60, false);
        assertSink(d256, "0.000000000000000000000000000000000000000000001401298464324817");
    }

    @Test
    public void testDifferentialAgainstTextOracle() {
        long seed0 = 0x5EED_1234_ABCDL;
        long seed1 = 0xCAFE_BABE_9876L;
        Rnd rnd = new Rnd(seed0, seed1);
        Decimal64 d64 = new Decimal64();
        Decimal128 d128 = new Decimal128();
        Decimal256 d256 = new Decimal256();
        Decimal256 ref = new Decimal256();

        final int samplesPerGenerator = 500;
        for (int gen = 0; gen < DOUBLE_GENERATOR_COUNT; gen++) {
            for (int[] ps : DECIMAL_TYPES) {
                int precision = ps[0];
                int scale = ps[1];
                for (int i = 0; i < samplesPerGenerator; i++) {
                    double v = generateDouble(rnd, gen, scale, false);
                    try {
                        assertMatchesReference(v, precision, scale, false, d64, d128, d256, ref);
                        assertMatchesReference(v, precision, scale, true, d64, d128, d256, ref);
                    } catch (AssertionError e) {
                        throw new AssertionError(
                                "seed=(" + seed0 + ", " + seed1 + ") gen=" + gen
                                        + " p=" + precision + " s=" + scale
                                        + " v=" + v + " bits=0x" + Long.toHexString(Double.doubleToRawLongBits(v))
                                        + ": " + e.getMessage(),
                                e
                        );
                    }
                }
            }
        }
    }

    @Test
    public void testFailureLeavesTargetUnchanged() {
        Decimal64 d64 = new Decimal64(777, 2);
        Assert.assertThrows(NumericException.class, () -> Numbers.doubleToDecimal(123.456, d64, 5, 2, false));
        Assert.assertEquals(777L, d64.getValue());
        Assert.assertEquals(2, d64.getScale());

        Decimal128 d128 = new Decimal128(0, 888, 2);
        Assert.assertThrows(NumericException.class, () -> Numbers.doubleToDecimal(1000.0, d128, 4, 2, false));
        Assert.assertEquals(0L, d128.getHigh());
        Assert.assertEquals(888L, d128.getLow());
        Assert.assertEquals(2, d128.getScale());

        Decimal256 d256 = new Decimal256(0, 0, 0, 999, 2);
        Assert.assertThrows(NumericException.class, () -> Numbers.doubleToDecimal(1000.0, d256, 4, 2, false));
        Assert.assertEquals(999L, d256.getLl());
        Assert.assertEquals(2, d256.getScale());
    }

    @Test
    public void testInvalidPrecisionAndScaleArguments() {
        Decimal64 d64 = new Decimal64();
        Decimal128 d128 = new Decimal128();
        Decimal256 d256 = new Decimal256();

        double[] values = {0.0, -0.0, 1.0, 123.45};
        for (double v : values) {
            Assert.assertThrows(NumericException.class, () -> Numbers.doubleToDecimal(v, d64, 5, -1, false));
            Assert.assertThrows(NumericException.class, () -> Numbers.doubleToDecimal(v, d64, 19, 0, false));
            Assert.assertThrows(NumericException.class, () -> Numbers.doubleToDecimal(v, d64, 0, 0, false));
            Assert.assertThrows(NumericException.class, () -> Numbers.doubleToDecimal(v, d64, 4, 5, false));
            Assert.assertThrows(NumericException.class, () -> Numbers.doubleToDecimal(v, d64, 18, 19, false));

            Assert.assertThrows(NumericException.class, () -> Numbers.doubleToDecimal64(v, 5, -1, false));
            Assert.assertThrows(NumericException.class, () -> Numbers.doubleToDecimal64(v, 19, 0, false));
            Assert.assertThrows(NumericException.class, () -> Numbers.doubleToDecimal64(v, 0, 0, false));
            Assert.assertThrows(NumericException.class, () -> Numbers.doubleToDecimal64(v, 4, 5, false));
            Assert.assertThrows(NumericException.class, () -> Numbers.doubleToDecimal64(v, 18, 19, false));

            Assert.assertThrows(NumericException.class, () -> Numbers.doubleToDecimal(v, d128, 39, 0, false));
            Assert.assertThrows(NumericException.class, () -> Numbers.doubleToDecimal(v, d128, 38, 39, false));
            Assert.assertThrows(NumericException.class, () -> Numbers.doubleToDecimal(v, d256, 77, 0, false));
            Assert.assertThrows(NumericException.class, () -> Numbers.doubleToDecimal(v, d256, 76, 77, false));
        }
    }

    @Test
    public void testLossyTruncation() throws NumericException {
        // Truncates, never rounds
        assertTarget64(123.456, 5, 2, true, "123.45");
        assertTarget64(-123.456, 5, 2, true, "-123.45");
        assertTarget64(123.456, 3, 0, true, "123");
        assertTarget64(0.999, 5, 1, true, "0.9");
        assertTarget64(0.999, 5, 0, true, "0");
        assertTarget64(0.009, 5, 2, true, "0.00");
        assertTarget64(-0.009, 5, 2, true, "0.00");
        assertTarget64(10.05, 5, 1, true, "10.0");
        assertTarget64(1e-25, 18, 2, true, "0.00");
        assertTarget64(Double.MIN_VALUE, 18, 2, true, "0.00");
        assertTarget64(-Double.MIN_VALUE, 18, 2, true, "0.00");
        assertTarget64(42.7, 5, 0, true, "42");

        Decimal64 d64 = new Decimal64();
        Assert.assertThrows(NumericException.class, () -> Numbers.doubleToDecimal(1000.123, d64, 3, 0, true));
        Assert.assertThrows(NumericException.class, () -> Numbers.doubleToDecimal64(1000.123, 3, 0, true));
    }

    @Test
    public void testNonFiniteThrows() {
        Decimal64 d64 = new Decimal64();
        Decimal128 d128 = new Decimal128();
        Decimal256 d256 = new Decimal256();

        double[] nonFinite = {
                Double.NaN,
                Double.longBitsToDouble(0x7ff8000000000042L),
                Double.POSITIVE_INFINITY,
                Double.NEGATIVE_INFINITY
        };
        for (double v : nonFinite) {
            Assert.assertThrows(NumericException.class, () -> Numbers.doubleToDecimal(v, d64, 5, 2, false));
            Assert.assertThrows(NumericException.class, () -> Numbers.doubleToDecimal(v, d64, 5, 2, true));
            Assert.assertThrows(NumericException.class, () -> Numbers.doubleToDecimal(v, d128, 25, 2, false));
            Assert.assertThrows(NumericException.class, () -> Numbers.doubleToDecimal(v, d256, 55, 2, false));
            Assert.assertThrows(NumericException.class, () -> Numbers.doubleToDecimal64(v, 5, 2, false));
            Assert.assertThrows(NumericException.class, () -> Numbers.doubleToDecimal64(v, 5, 2, true));
        }
    }

    @Test
    public void testNonLossyScaleAndPrecisionOverflows() {
        Decimal64 d64 = new Decimal64();
        Decimal256 d256 = new Decimal256();

        Assert.assertThrows(NumericException.class, () -> Numbers.doubleToDecimal(0.001, d64, 4, 2, false));
        Assert.assertThrows(NumericException.class, () -> Numbers.doubleToDecimal64(0.001, 4, 2, false));
        Assert.assertThrows(NumericException.class, () -> Numbers.doubleToDecimal(123.456, d64, 5, 2, false));
        Assert.assertThrows(NumericException.class, () -> Numbers.doubleToDecimal64(123.456, 5, 2, false));
        Assert.assertThrows(NumericException.class, () -> Numbers.doubleToDecimal(42.7, d64, 5, 0, false));
        Assert.assertThrows(NumericException.class, () -> Numbers.doubleToDecimal64(42.7, 5, 0, false));
        Assert.assertThrows(NumericException.class, () -> Numbers.doubleToDecimal(1e-77, d256, 76, 76, false));
        Assert.assertThrows(NumericException.class, () -> Numbers.doubleToDecimal(Double.MIN_VALUE, d256, 76, 76, false));
        Assert.assertThrows(NumericException.class, () -> Numbers.doubleToDecimal(Double.MIN_NORMAL, d256, 76, 76, false));

        Assert.assertThrows(NumericException.class, () -> Numbers.doubleToDecimal(1000.0, d64, 4, 2, false));
        Assert.assertThrows(NumericException.class, () -> Numbers.doubleToDecimal64(1000.0, 4, 2, false));
        Assert.assertThrows(NumericException.class, () -> Numbers.doubleToDecimal(-10_000.0, d64, 5, 2, false));
        Assert.assertThrows(NumericException.class, () -> Numbers.doubleToDecimal64(-10_000.0, 5, 2, false));
        Assert.assertThrows(NumericException.class, () -> Numbers.doubleToDecimal(1e17, d64, 18, 1, false));
        Assert.assertThrows(NumericException.class, () -> Numbers.doubleToDecimal64(1e17, 18, 1, false));
        Assert.assertThrows(NumericException.class, () -> Numbers.doubleToDecimal(Double.MAX_VALUE, d256, 76, 0, false));
        Assert.assertThrows(NumericException.class, () -> Numbers.doubleToDecimal(-Double.MAX_VALUE, d256, 76, 0, false));
    }

    @Test
    public void testOfDigitsAndPowerAndRyuScratch() {
        Decimal64 d64 = new Decimal64();
        int[] s64 = d64.ryuScratch();
        Assert.assertEquals(1, s64.length);
        Assert.assertSame(s64, d64.ryuScratch());

        d64.ofDigitsAndPower(123L, 3);
        assertSink(d64, "123000");
        Assert.assertEquals(0, d64.getScale());
        d64.ofDigitsAndPower(123L, -2);
        assertSink(d64, "1.23");
        Assert.assertEquals(2, d64.getScale());
        d64.ofDigitsAndPower(0L, 25);
        assertSink(d64, "0");
        Assert.assertThrows(NumericException.class, () -> d64.ofDigitsAndPower(1L, 19));

        Decimal128 d128 = new Decimal128();
        int[] s128 = d128.ryuScratch();
        Assert.assertEquals(1, s128.length);
        Assert.assertSame(s128, d128.ryuScratch());

        d128.ofDigitsAndPower(123L, 20);
        assertSink(d128, "12300000000000000000000");
        Assert.assertEquals(0, d128.getScale());
        d128.ofDigitsAndPower(123L, -4);
        assertSink(d128, "0.0123");
        Assert.assertEquals(4, d128.getScale());
        Assert.assertThrows(NumericException.class, () -> d128.ofDigitsAndPower(1L, 38));

        Decimal256 d256 = new Decimal256();
        int[] s256 = d256.ryuScratch();
        Assert.assertEquals(1, s256.length);
        Assert.assertSame(s256, d256.ryuScratch());

        d256.ofDigitsAndPower(123L, 40);
        assertSink(d256, "1230000000000000000000000000000000000000000");
        Assert.assertEquals(0, d256.getScale());
        d256.ofDigitsAndPower(123L, -5);
        assertSink(d256, "0.00123");
        Assert.assertEquals(5, d256.getScale());
        Assert.assertThrows(NumericException.class, () -> d256.ofDigitsAndPower(1L, 76));
    }

    @Test
    public void testZeros() throws NumericException {
        assertTarget64(0.0, 5, 2, false, "0.00");
        assertTarget64(-0.0, 5, 2, false, "0.00");
        assertTarget64(0.0, 5, 0, false, "0");
        assertTarget64(-0.0, 5, 0, false, "0");
        assertTarget64(0.0, 18, 18, false, "0.000000000000000000");
        assertTarget64(-0.0, 18, 18, false, "0.000000000000000000");
    }

    private static long nextBoundedLong(Rnd rnd, long bound) {
        return Long.remainderUnsigned(rnd.nextLong(), bound);
    }

    private static boolean tryNumeric(ThrowingRunnable action) {
        try {
            action.run();
            return true;
        } catch (NumericException e) {
            return false;
        } catch (Throwable t) {
            throw new AssertionError("unexpected exception", t);
        }
    }

    private void assertMatchesReference(
            double v,
            int precision,
            int scale,
            boolean lossy,
            Decimal64 d64,
            Decimal128 d128,
            Decimal256 d256,
            Decimal256 ref
    ) {
        ss.clear();
        Numbers.append(ss, v);
        boolean refOk = tryNumeric(() -> DecimalParser.parse(ref, ss, 0, ss.length(), precision, scale, false, lossy));

        Assert.assertEquals(
                "Decimal256 outcome mismatch (lossy=" + lossy + ")",
                refOk,
                tryNumeric(() -> Numbers.doubleToDecimal(v, d256, precision, scale, lossy))
        );
        if (refOk) {
            Assert.assertEquals(ref.getScale(), d256.getScale());
            Assert.assertEquals(ref.getHh(), d256.getHh());
            Assert.assertEquals(ref.getHl(), d256.getHl());
            Assert.assertEquals(ref.getLh(), d256.getLh());
            Assert.assertEquals(ref.getLl(), d256.getLl());
        }

        if (precision <= Decimal128.MAX_PRECISION) {
            Assert.assertEquals(
                    "Decimal128 outcome mismatch (lossy=" + lossy + ")",
                    refOk,
                    tryNumeric(() -> Numbers.doubleToDecimal(v, d128, precision, scale, lossy))
            );
            if (refOk) {
                Assert.assertEquals(ref.getScale(), d128.getScale());
                Assert.assertEquals(ref.getLh(), d128.getHigh());
                Assert.assertEquals(ref.getLl(), d128.getLow());
            }
        }

        if (precision <= Decimal64.MAX_PRECISION) {
            Assert.assertEquals(
                    "Decimal64 outcome mismatch (lossy=" + lossy + ")",
                    refOk,
                    tryNumeric(() -> Numbers.doubleToDecimal(v, d64, precision, scale, lossy))
            );
            if (refOk) {
                Assert.assertEquals(ref.getScale(), d64.getScale());
                Assert.assertEquals(ref.getLl(), d64.getValue());
            }

            long[] fast64Val = new long[1];
            Assert.assertEquals(
                    "doubleToDecimal64 outcome mismatch (lossy=" + lossy + ")",
                    refOk,
                    tryNumeric(() -> fast64Val[0] = Numbers.doubleToDecimal64(v, precision, scale, lossy))
            );
            if (refOk) {
                Assert.assertEquals(ref.getLl(), fast64Val[0]);
            }
        }
    }

    private void assertSink(Sinkable d, String expected) {
        ss.clear();
        d.toSink(ss);
        Assert.assertEquals(expected, ss.toString());
    }

    private void assertTarget64(double value, int precision, int scale, boolean lossy, String expected) throws NumericException {
        Decimal64 d64 = new Decimal64();
        Numbers.doubleToDecimal(value, d64, precision, scale, lossy);
        assertSink(d64, expected);
        Assert.assertEquals(d64.getValue(), Numbers.doubleToDecimal64(value, precision, scale, lossy));
    }
}
