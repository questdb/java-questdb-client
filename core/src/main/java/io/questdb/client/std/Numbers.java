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

package io.questdb.client.std;

import io.questdb.client.std.fastdouble.FastDoubleParser;
import io.questdb.client.std.str.CharSink;
import io.questdb.client.std.str.Utf8Sequence;

import java.util.Arrays;

public final class Numbers {
    public static final int INT_NULL = Integer.MIN_VALUE;
    public static final int IPv4_NULL = 0;
    public static final int MAX_DOUBLE_SCALE = 19;
    public static final int SIGNIFICAND_WIDTH = 53;
    public static final long SIGN_BIT_MASK = 0x8000000000000000L;
    public static final char[] hexDigits = {'0', '1', '2', '3', '4', '5', '6', '7', '8', '9', 'a', 'b', 'c', 'd', 'e', 'f'};
    public final static int[] hexNumbers;
    public static final long[] pow10;
    private static final char[] CHARS_INF = {'I', 'n', 'f', 'i', 'n', 'i', 't', 'y'};
    private static final char[] CHARS_NEG_INF = {'-', 'I', 'n', 'f', 'i', 'n', 'i', 't', 'y'};
    private static final int[] DOUBLE_DIGIT_PAIRS = new int[100];
    private static final long EXP_BIT_MASK = 0x7FF0000000000000L;
    private static final int EXP_SHIFT = SIGNIFICAND_WIDTH - 1;
    // Maps ASCII chars in [48, 122] (i.e. '0'..'z'), shifted by -48, to the
    // 5-bit base32 digit, or -1 if not a valid geohash character. Matches the
    // server-side alphabet in io.questdb.cairo.GeoHashes#base32Indexes: digits
    // 0-9 plus consonants/vowels b c d e f g h j k m n p q r s t u v w x y z
    // (case insensitive); 'a', 'i', 'l', 'o' are reserved and decode to -1.
    private static final byte[] GEOHASH_BASE32_INDEXES = {
            0, 1, 2, 3, 4, 5, 6, 7,         // '0'..'7'
            8, 9, -1, -1, -1, -1, -1, -1,   // '8','9',':',';','<','=','>','?'
            -1, -1, 10, 11, 12, 13, 14, 15, // '@','A','B'..'G'
            16, -1, 17, 18, -1, 19, 20, -1, // 'H','I','J','K','L','M','N','O'
            21, 22, 23, 24, 25, 26, 27, 28, // 'P'..'W'
            29, 30, 31, -1, -1, -1, -1, -1, // 'X','Y','Z','[','\\',']','^','_'
            -1, -1, 10, 11, 12, 13, 14, 15, // '`','a','b'..'g'
            16, -1, 17, 18, -1, 19, 20, -1, // 'h','i','j','k','l','m','n','o'
            21, 22, 23, 24, 25, 26, 27, 28, // 'p'..'w'
            29, 30, 31                      // 'x','y','z'
    };
    private static final double[] POW10_DOUBLE = {
            1e0, 1e1, 1e2, 1e3, 1e4, 1e5, 1e6, 1e7, 1e8, 1e9,
            1e10, 1e11, 1e12, 1e13, 1e14, 1e15, 1e16, 1e17, 1e18
    };
    private static final long SIGNIF_BIT_MASK = 0x000FFFFFFFFFFFFFL;
    private static final LongHexAppender[] longHexAppender = new LongHexAppender[Long.SIZE + 1];
    private static final LongHexAppender[] longHexAppenderPad64 = new LongHexAppender[Long.SIZE + 1];
    private static final ThreadLocal<DoubleScratch> tlDoubleScratch = new ThreadLocal<>(DoubleScratch::new);

    private Numbers() {
    }

    public static void append(CharSink<?> sink, final int value) {
        int i = value;
        if (i < 0) {
            if (i == Numbers.INT_NULL) {
                sink.putAscii("null");
                return;
            }
            sink.putAscii('-');
            i = -i;
        }
        if (i < 10) {
            sink.putAscii((char) ('0' + i));
        } else if (i < 100) {  // two
            appendInt2(sink, i);
        } else if (i < 1000) { // three
            appendInt3(sink, i);
        } else if (i < 10000) { // four
            appendInt4(sink, i);
        } else if (i < 100000) { // five
            appendInt5(sink, i);
        } else if (i < 1000000) { // six
            appendInt6(sink, i);
        } else if (i < 10000000) { // seven
            appendInt7(sink, i);
        } else if (i < 100000000) { // eight
            appendInt8(sink, i);
        } else if (i < 1000000000) { // nine
            appendInt9(sink, i);
        } else {
            // ten
            appendInt10(sink, i);
        }
    }

    public static void append(CharSink<?> sink, final long value) {
        append(sink, value, true);
    }

    public static void append(CharSink<?> sink, final long value, final boolean checkNaN) {
        long i = value;
        if (i < 0) {
            if (i == Long.MIN_VALUE) {
                if (checkNaN) {
                    sink.putAscii("null");
                } else {
                    // we cannot negate Long.MIN_VALUE, so we have to special case it
                    sink.putAscii("-9223372036854775808");
                }
                return;
            }
            sink.putAscii('-');
            i = -i;
        }

        if (i < 10) {
            sink.putAscii((char) ('0' + i));
        } else if (i < 100) {  // two
            appendLong2(sink, i);
        } else if (i < 1000) { // three
            appendLong3(sink, i);
        } else if (i < 10000) { // four
            appendLong4(sink, i);
        } else if (i < 100000) { // five
            appendLong5(sink, i);
        } else if (i < 1000000) { // six
            appendLong6(sink, i);
        } else if (i < 10000000) { // seven
            appendLong7(sink, i);
        } else if (i < 100000000) { // eight
            appendLong8(sink, i);
        } else if (i < 1000000000) { // nine
            appendLong9(sink, i);
        } else if (i < 10000000000L) {
            appendLong10(sink, i);
        } else if (i < 100000000000L) { //  eleven
            appendLong11(sink, i);
        } else if (i < 1000000000000L) { //  twelve
            appendLong12(sink, i);
        } else if (i < 10000000000000L) { //  thirteen
            appendLong13(sink, i);
        } else if (i < 100000000000000L) { //  fourteen
            appendLong14(sink, i);
        } else if (i < 1000000000000000L) { //  fifteen
            appendLong15(sink, i);
        } else if (i < 10000000000000000L) { //  sixteen
            appendLong16(sink, i);
        } else if (i < 100000000000000000L) { //  seventeen
            appendLong17(sink, i);
        } else if (i < 1000000000000000000L) { //  eighteen
            appendLong18(sink, i);
        } else { //  nineteen
            appendLong19(sink, i);
        }
    }

    public static void append(CharSink<?> sink, double value) {
        append(sink, value, MAX_DOUBLE_SCALE);
    }

    public static void append(CharSink<?> sink, double value, int scale) {
        // Keep this wrapper small so C2 inlines it and keeps sink.putAscii monomorphic
        // at each call site. Custom sinks must not re-enter append(..., double, ...)
        // before copying out of the thread-local scratch buffer.
        final DoubleScratch scratch = tlDoubleScratch.get();
        final int packed = formatDouble(scratch, value, scale);
        sink.putAscii(scratch.chars, packed >>> 8, packed & 0xff);
    }

    public static void appendHex(CharSink<?> sink, long value, boolean pad) {
        int bit = value == 0 ? 0 : 64 - Long.numberOfLeadingZeros(value);
        LongHexAppender[] array = pad ? longHexAppenderPad64 : longHexAppender;
        array[bit].append(sink, value);
    }

    public static int ceilPow2(int value) {
        int i = value;
        if ((i != 0) && (i & (i - 1)) > 0) {
            i |= (i >>> 1);
            i |= (i >>> 2);
            i |= (i >>> 4);
            i |= (i >>> 8);
            i |= (i >>> 16);
            i++;

            if (i < 0) {
                i >>>= 1;
            }
        }

        return i;
    }

    public static int decodeHighInt(long val) {
        return (int) (val >> 32);
    }

    public static int decodeLowInt(long val) {
        return (int) (val & 0xffffffffL);
    }

    /**
     * Converts a double directly to a {@link Decimal} with the specified target precision and scale,
     * bypassing string formatting and re-parsing.
     *
     * @param value     the double value to convert
     * @param target    the Decimal sink to populate
     * @param precision the target precision (max total digits)
     * @param scale     the target scale (digits after decimal point)
     * @param lossy     if true, truncates (not rounds) extra fractional digits to fit the target scale
     * @throws NumericException if value is non-finite or precision/scale validation fails
     */
    public static void doubleToDecimal(
            double value,
            Decimal target,
            int precision,
            int scale,
            boolean lossy
    ) throws NumericException {
        final long doubleBits = Double.doubleToRawLongBits(value);
        final int ieeeExponent = (int) ((doubleBits & EXP_BIT_MASK) >> EXP_SHIFT);
        if (ieeeExponent == 2047) {
            throw NumericException.instance().put("not a finite double");
        }
        if (scale < 0 || scale > target.getMaxScale()) {
            throw NumericException.instance().put("scale out of range: ").put(scale);
        }
        if (precision < 1 || precision > target.getMaxPrecision() || scale > precision) {
            throw NumericException.instance().put("precision out of range: ").put(precision);
        }

        final long ieeeMantissa = doubleBits & SIGNIF_BIT_MASK;
        if (ieeeExponent == 0 && ieeeMantissa == 0L) {
            target.ofZero();
            target.setScale(scale);
            return;
        }

        final boolean negative = (doubleBits & SIGN_BIT_MASK) != 0L;
        final double abs = Math.abs(value);
        if (scale <= Decimal64.MAX_SCALE) {
            final double scalePow = POW10_DOUBLE[scale];
            final double scaled = abs * scalePow;
            if (scaled < 0x1.0p51) {
                final long m = (long) (scaled + 0.5);
                if ((double) m / scalePow == abs) {
                    if (precision <= Decimal64.MAX_PRECISION && m >= pow10[precision]) {
                        throw NumericException.instance()
                                .put("precision overflow for target precision ").put(precision);
                    }
                    target.ofDigitsAndPower(m, 0);
                    target.setScale(scale);
                    if (negative) {
                        target.negate();
                    }
                    return;
                }
                if (!lossy) {
                    throw NumericException.instance()
                            .put("scale overflow for target scale ").put(scale);
                }
            }
        }

        doubleToDecimalSlow(abs, negative, ieeeMantissa, ieeeExponent, target, precision, scale, lossy);
    }

    /**
     * Converts a double to a signed 64-bit unscaled decimal value at {@code scale}
     * for targets with {@code precision <= 18} and {@code 0 <= scale <= precision}.
     *
     * @param value     the double value to convert
     * @param precision the target precision (1..18)
     * @param scale     the target scale (0..precision)
     * @param lossy     if true, truncates (not rounds) extra fractional digits to fit the target scale
     * @return the unscaled signed 64-bit decimal value at {@code scale}
     * @throws NumericException if value is non-finite or precision/scale validation fails
     */
    public static long doubleToDecimal64(
            double value,
            int precision,
            int scale,
            boolean lossy
    ) throws NumericException {
        final long doubleBits = Double.doubleToRawLongBits(value);
        final int ieeeExponent = (int) ((doubleBits & EXP_BIT_MASK) >> EXP_SHIFT);
        if (ieeeExponent == 2047) {
            throw NumericException.instance().put("not a finite double");
        }
        if (scale < 0 || scale > Decimal64.MAX_SCALE) {
            throw NumericException.instance().put("scale out of range: ").put(scale);
        }
        if (precision < 1 || precision > Decimal64.MAX_PRECISION || scale > precision) {
            throw NumericException.instance().put("precision out of range: ").put(precision);
        }

        final long ieeeMantissa = doubleBits & SIGNIF_BIT_MASK;
        if (ieeeExponent == 0 && ieeeMantissa == 0L) {
            return 0L;
        }

        final boolean negative = (doubleBits & SIGN_BIT_MASK) != 0L;
        final double abs = Math.abs(value);
        final double scalePow = POW10_DOUBLE[scale];
        final double scaled = abs * scalePow;
        if (scaled < 0x1.0p51) {
            final long m = (long) (scaled + 0.5);
            if ((double) m / scalePow == abs) {
                if (m >= pow10[precision]) {
                    throw NumericException.instance()
                            .put("precision overflow for target precision ").put(precision);
                }
                return negative ? -m : m;
            }
            if (!lossy) {
                throw NumericException.instance()
                        .put("scale overflow for target scale ").put(scale);
            }
        }

        return doubleToDecimal64Slow(abs, negative, ieeeMantissa, ieeeExponent, precision, scale, lossy);
    }

    public static long encodeLowHighInts(int low, int high) {
        return ((Integer.toUnsignedLong(high)) << 32L) | Integer.toUnsignedLong(low);
    }

    public static int hexToDecimal(int c) throws NumericException {
        if (c > 127) {
            throw NumericException.instance().put("invalid hex character code: ").put(c);
        }
        int r = hexNumbers[c];
        if (r == -1) {
            throw NumericException.instance().put("invalid hex character: '").put((char) c).put('\'');
        }
        return r;
    }

    public static int msb(int value) {
        return 31 - Integer.numberOfLeadingZeros(value);
    }

    public static boolean notDigit(char c) {
        return c < '0' || c > '9';
    }

    public static double parseDouble(CharSequence sequence) throws NumericException {
        return FastDoubleParser.parseDouble(sequence, true);
    }

    /**
     * Decodes a geohash string in standard base32 alphabet into a packed long.
     * Each character contributes 5 bits (most significant first), so the result
     * occupies the low {@code 5 * sequence.length()} bits. Length must be in
     * {@code [1, 12]} — i.e. at most {@code GEOLONG_MAX_BITS} (60) bits of
     * precision. The alphabet matches the server-side parser: digits
     * {@code 0-9} and consonants/vowels {@code b c d e f g h j k m n p q r s t
     * u v w x y z}, case insensitive; {@code a, i, l, o} are not valid.
     *
     * @throws NumericException if {@code sequence} is null/empty, longer than 12
     *                          characters, or contains a non-base32 character.
     */
    public static long parseGeoHashBase32(CharSequence sequence) throws NumericException {
        if (sequence == null) {
            throw NumericException.instance().put("null geohash string");
        }
        return parseGeoHashBase32(sequence, 0, sequence.length());
    }

    public static long parseGeoHashBase32(CharSequence sequence, int lo, int hi) throws NumericException {
        if (hi <= lo) {
            throw NumericException.instance().put("empty geohash string");
        }
        if (hi - lo > 12) {
            throw NumericException.instance()
                    .put("geohash string exceeds 12 characters: ").put(hi - lo);
        }
        long bits = 0;
        for (int i = lo; i < hi; i++) {
            int c = sequence.charAt(i);
            int idx = (c > 47 && c < 123) ? GEOHASH_BASE32_INDEXES[c - 48] : -1;
            if (idx < 0) {
                throw NumericException.instance()
                        .put("invalid geohash character at index ").put(i - lo)
                        .put(": ").put(sequence);
            }
            bits = (bits << 5) | idx;
        }
        return bits;
    }

    public static int parseHexInt(CharSequence sequence) throws NumericException {
        return parseHexInt(sequence, 0, sequence.length());
    }

    public static int parseHexInt(CharSequence sequence, int lo, int hi) throws NumericException {
        if (hi == 0) {
            throw NumericException.instance().put("empty hex string");
        }

        int val = 0;
        int r;
        for (int i = lo; i < hi; i++) {
            int c = sequence.charAt(i);
            int n = val << 4;
            r = n + hexToDecimal(c);
            val = r;
        }
        return val;
    }

    public static long parseHexLong(CharSequence sequence) throws NumericException {
        return parseHexLong(sequence, 0, sequence.length());
    }

    /**
     * Parses a hexadecimal sequence into a long, reading a full-width 16-digit word as its
     * TWO'S-COMPLEMENT value: {@code ffffffffffffffff} is {@code -1}, not an error. This matches
     * {@link #parseHexInt(CharSequence, int, int)} beside it and the server-side {@code io.questdb.std.Numbers}
     * of the same name, whose {@code Long256} decoding depends on the wrap.
     * <p>
     * <b>Anything longer than 16 significant digits silently discards its high bits</b>, and a caller
     * parsing a COUNT it did not choose must bound the digits itself rather than lean on this method to
     * do it. Each overflow residue breaks a length-prefixed format its own way, and
     * {@code AbstractChunkedResponse} is the worked example: an HTTP chunk size of
     * {@code 8000000000000000} wraps negative and hangs a framing state machine, one of
     * {@code 10000000000000000} wraps to zero and reads as the terminal chunk (a truncated body reported
     * as complete), and longer values wrap to short positive counts that mis-frame everything after them.
     * It guards by counting significant digits BEFORE calling here, which is the only form that works -
     * the zero residue is indistinguishable from a genuine {@code 0} once parsed.
     *
     * @param sequence the characters to parse
     * @param lo       inclusive start
     * @param hi       exclusive end
     * @return the parsed value, wrapping on overflow
     * @throws NumericException if the sequence is empty or holds a non-hex character
     */
    public static long parseHexLong(CharSequence sequence, int lo, int hi) throws NumericException {
        if (hi == 0) {
            throw NumericException.instance().put("empty hex string");
        }

        long val = 0;
        long r;
        for (int i = lo; i < hi; i++) {
            int c = sequence.charAt(i);
            long n = val << 4;
            r = n + hexToDecimal(c);
            val = r;
        }
        return val;
    }

    public static int parseIPv4(CharSequence sequence) throws NumericException {
        if (sequence == null || Chars.equalsIgnoreCase("null", sequence)) {
            return IPv4_NULL;
        }
        return parseIPv4_0(sequence, 0, sequence.length());
    }

    public static int parseIPv4_0(CharSequence sequence, final int p, int lim) throws NumericException {
        if (lim == 0) {
            throw NumericException.instance().put("empty IPv4 address string");
        }

        int hi;
        int lo = p;
        int num;
        int ipv4 = 0;
        int count = 0;

        final char sign = sequence.charAt(lo);

        // removes any leading dots
        if (notDigit(sign)) {
            if (sign == '.') {
                do {
                    lo++;
                } while (lo < lim && sequence.charAt(lo) == '.');
                if (lo == lim) {
                    throw NumericException.instance().put("IPv4 address must have 4 octets, found: 1");
                }
            } else {
                throw NumericException.instance().put("invalid IPv4 address: ").put(sequence);
            }
        }

        while ((hi = Chars.indexOf(sequence, lo, '.')) > -1 && count < 3) {
            num = parseInt(sequence, lo, hi);
            if (num > 255) {
                throw NumericException.instance().put("IPv4 octet out of range [0-255]: ").put(num);
            }
            ipv4 = (ipv4 << 8) | num;
            count++;
            lo = hi + 1;
        }

        if (count != 3) {
            throw NumericException.instance().put("IPv4 address must have 4 octets, found: ").put(count + 1);
        }

        // removes any trailing dots
        if ((hi = Chars.indexOf(sequence, lo, '.')) > -1) {
            num = parseInt(sequence, lo, hi);
            hi++;
            while (hi < lim) {
                if (sequence.charAt(hi) == '.') {
                    hi++;
                } else {
                    throw NumericException.instance().put("invalid character in IPv4 address: ").put(sequence);
                }
            }
        } else {
            num = parseInt(sequence, lo, lim);
        }

        if (num > 255) {
            throw NumericException.instance().put("IPv4 octet out of range [0-255]: ").put(num);
        }

        return (ipv4 << 8) | num;
    }

    public static int parseInt(CharSequence sequence) throws NumericException {
        if (sequence == null) {
            throw NumericException.instance().put("null string");
        }

        return parseInt0(sequence, 0, sequence.length());
    }

    public static int parseInt(CharSequence sequence, int p, int lim) throws NumericException {
        if (sequence == null) {
            throw NumericException.instance().put("null string");
        }
        return parseInt0(sequence, p, lim);
    }

    public static long parseLong(CharSequence sequence) throws NumericException {
        if (sequence == null) {
            throw NumericException.instance().put("null string");
        }
        return parseLong0(sequence, sequence.length());
    }

    public static long parseLong(Utf8Sequence sequence) throws NumericException {
        if (sequence == null) {
            throw NumericException.instance().put("null string");
        }
        return parseLong0(sequence.asAsciiCharSequence(), sequence.size());
    }

    private static void appendInt10(CharSink<?> sink, int i) {
        int c;
        sink.putAscii((char) ('0' + i / 1000000000));
        sink.putAscii((char) ('0' + (c = i % 1000000000) / 100000000));
        sink.putAscii((char) ('0' + (c %= 100000000) / 10000000));
        sink.putAscii((char) ('0' + (c %= 10000000) / 1000000));
        sink.putAscii((char) ('0' + (c %= 1000000) / 100000));
        sink.putAscii((char) ('0' + (c %= 100000) / 10000));
        sink.putAscii((char) ('0' + (c %= 10000) / 1000));
        sink.putAscii((char) ('0' + (c %= 1000) / 100));
        sink.putAscii((char) ('0' + (c %= 100) / 10));
        sink.putAscii((char) ('0' + (c % 10)));
    }

    private static void appendInt2(CharSink<?> sink, int i) {
        sink.putAscii((char) ('0' + i / 10));
        sink.putAscii((char) ('0' + i % 10));
    }

    private static void appendInt3(CharSink<?> sink, int i) {
        int c;
        sink.putAscii((char) ('0' + i / 100));
        sink.putAscii((char) ('0' + (c = i % 100) / 10));
        sink.putAscii((char) ('0' + (c % 10)));
    }

    private static void appendInt4(CharSink<?> sink, int i) {
        int c;
        sink.putAscii((char) ('0' + i / 1000));
        sink.putAscii((char) ('0' + (c = i % 1000) / 100));
        sink.putAscii((char) ('0' + (c %= 100) / 10));
        sink.putAscii((char) ('0' + (c % 10)));
    }

    private static void appendInt5(CharSink<?> sink, int i) {
        int c;
        sink.putAscii((char) ('0' + i / 10000));
        sink.putAscii((char) ('0' + (c = i % 10000) / 1000));
        sink.putAscii((char) ('0' + (c %= 1000) / 100));
        sink.putAscii((char) ('0' + (c %= 100) / 10));
        sink.putAscii((char) ('0' + (c % 10)));
    }

    private static void appendInt6(CharSink<?> sink, int i) {
        int c;
        sink.putAscii((char) ('0' + i / 100000));
        sink.putAscii((char) ('0' + (c = i % 100000) / 10000));
        sink.putAscii((char) ('0' + (c %= 10000) / 1000));
        sink.putAscii((char) ('0' + (c %= 1000) / 100));
        sink.putAscii((char) ('0' + (c %= 100) / 10));
        sink.putAscii((char) ('0' + (c % 10)));
    }

    private static void appendInt7(CharSink<?> sink, int i) {
        int c;
        sink.putAscii((char) ('0' + i / 1000000));
        sink.putAscii((char) ('0' + (c = i % 1000000) / 100000));
        sink.putAscii((char) ('0' + (c %= 100000) / 10000));
        sink.putAscii((char) ('0' + (c %= 10000) / 1000));
        sink.putAscii((char) ('0' + (c %= 1000) / 100));
        sink.putAscii((char) ('0' + (c %= 100) / 10));
        sink.putAscii((char) ('0' + (c % 10)));
    }

    private static void appendInt8(CharSink<?> sink, int i) {
        int c;
        sink.putAscii((char) ('0' + i / 10000000));
        sink.putAscii((char) ('0' + (c = i % 10000000) / 1000000));
        sink.putAscii((char) ('0' + (c %= 1000000) / 100000));
        sink.putAscii((char) ('0' + (c %= 100000) / 10000));
        sink.putAscii((char) ('0' + (c %= 10000) / 1000));
        sink.putAscii((char) ('0' + (c %= 1000) / 100));
        sink.putAscii((char) ('0' + (c %= 100) / 10));
        sink.putAscii((char) ('0' + (c % 10)));
    }

    private static void appendInt9(CharSink<?> sink, int i) {
        int c;
        sink.putAscii((char) ('0' + i / 100000000));
        sink.putAscii((char) ('0' + (c = i % 100000000) / 10000000));
        sink.putAscii((char) ('0' + (c %= 10000000) / 1000000));
        sink.putAscii((char) ('0' + (c %= 1000000) / 100000));
        sink.putAscii((char) ('0' + (c %= 100000) / 10000));
        sink.putAscii((char) ('0' + (c %= 10000) / 1000));
        sink.putAscii((char) ('0' + (c %= 1000) / 100));
        sink.putAscii((char) ('0' + (c %= 100) / 10));
        sink.putAscii((char) ('0' + (c % 10)));
    }

    private static void appendLong10(CharSink<?> sink, long i) {
        long c;
        sink.putAscii((char) ('0' + i / 1000000000L));
        sink.putAscii((char) ('0' + (c = i % 1000000000L) / 100000000));
        sink.putAscii((char) ('0' + (c %= 100000000) / 10000000));
        sink.putAscii((char) ('0' + (c %= 10000000) / 1000000));
        sink.putAscii((char) ('0' + (c %= 1000000) / 100000));
        sink.putAscii((char) ('0' + (c %= 100000) / 10000));
        sink.putAscii((char) ('0' + (c %= 10000) / 1000));
        sink.putAscii((char) ('0' + (c %= 1000) / 100));
        sink.putAscii((char) ('0' + (c %= 100) / 10));
        sink.putAscii((char) ('0' + (c % 10)));
    }

    private static void appendLong11(CharSink<?> sink, long i) {
        long c;
        sink.putAscii((char) ('0' + i / 10000000000L));
        sink.putAscii((char) ('0' + (c = i % 10000000000L) / 1000000000));
        sink.putAscii((char) ('0' + (c %= 1000000000) / 100000000));
        sink.putAscii((char) ('0' + (c %= 100000000) / 10000000));
        sink.putAscii((char) ('0' + (c %= 10000000) / 1000000));
        sink.putAscii((char) ('0' + (c %= 1000000) / 100000));
        sink.putAscii((char) ('0' + (c %= 100000) / 10000));
        sink.putAscii((char) ('0' + (c %= 10000) / 1000));
        sink.putAscii((char) ('0' + (c %= 1000) / 100));
        sink.putAscii((char) ('0' + (c %= 100) / 10));
        sink.putAscii((char) ('0' + (c % 10)));
    }

    private static void appendLong12(CharSink<?> sink, long i) {
        long c;
        sink.putAscii((char) ('0' + i / 100000000000L));
        sink.putAscii((char) ('0' + (c = i % 100000000000L) / 10000000000L));
        sink.putAscii((char) ('0' + (c %= 10000000000L) / 1000000000));
        sink.putAscii((char) ('0' + (c %= 1000000000) / 100000000));
        sink.putAscii((char) ('0' + (c %= 100000000) / 10000000));
        sink.putAscii((char) ('0' + (c %= 10000000) / 1000000));
        sink.putAscii((char) ('0' + (c %= 1000000) / 100000));
        sink.putAscii((char) ('0' + (c %= 100000) / 10000));
        sink.putAscii((char) ('0' + (c %= 10000) / 1000));
        sink.putAscii((char) ('0' + (c %= 1000) / 100));
        sink.putAscii((char) ('0' + (c %= 100) / 10));
        sink.putAscii((char) ('0' + (c % 10)));
    }

    private static void appendLong13(CharSink<?> sink, long i) {
        long c;
        sink.putAscii((char) ('0' + i / 1000000000000L));
        sink.putAscii((char) ('0' + (c = i % 1000000000000L) / 100000000000L));
        sink.putAscii((char) ('0' + (c %= 100000000000L) / 10000000000L));
        sink.putAscii((char) ('0' + (c %= 10000000000L) / 1000000000));
        sink.putAscii((char) ('0' + (c %= 1000000000) / 100000000));
        sink.putAscii((char) ('0' + (c %= 100000000) / 10000000));
        sink.putAscii((char) ('0' + (c %= 10000000) / 1000000));
        sink.putAscii((char) ('0' + (c %= 1000000) / 100000));
        sink.putAscii((char) ('0' + (c %= 100000) / 10000));
        sink.putAscii((char) ('0' + (c %= 10000) / 1000));
        sink.putAscii((char) ('0' + (c %= 1000) / 100));
        sink.putAscii((char) ('0' + (c %= 100) / 10));
        sink.putAscii((char) ('0' + (c % 10)));
    }

    private static void appendLong14(CharSink<?> sink, long i) {
        long c;
        sink.putAscii((char) ('0' + i / 10000000000000L));
        sink.putAscii((char) ('0' + (c = i % 10000000000000L) / 1000000000000L));
        sink.putAscii((char) ('0' + (c %= 1000000000000L) / 100000000000L));
        sink.putAscii((char) ('0' + (c %= 100000000000L) / 10000000000L));
        sink.putAscii((char) ('0' + (c %= 10000000000L) / 1000000000));
        sink.putAscii((char) ('0' + (c %= 1000000000) / 100000000));
        sink.putAscii((char) ('0' + (c %= 100000000) / 10000000));
        sink.putAscii((char) ('0' + (c %= 10000000) / 1000000));
        sink.putAscii((char) ('0' + (c %= 1000000) / 100000));
        sink.putAscii((char) ('0' + (c %= 100000) / 10000));
        sink.putAscii((char) ('0' + (c %= 10000) / 1000));
        sink.putAscii((char) ('0' + (c %= 1000) / 100));
        sink.putAscii((char) ('0' + (c %= 100) / 10));
        sink.putAscii((char) ('0' + (c % 10)));
    }

    private static void appendLong15(CharSink<?> sink, long i) {
        long c;
        sink.putAscii((char) ('0' + i / 100000000000000L));
        sink.putAscii((char) ('0' + (c = i % 100000000000000L) / 10000000000000L));
        sink.putAscii((char) ('0' + (c %= 10000000000000L) / 1000000000000L));
        sink.putAscii((char) ('0' + (c %= 1000000000000L) / 100000000000L));
        sink.putAscii((char) ('0' + (c %= 100000000000L) / 10000000000L));
        sink.putAscii((char) ('0' + (c %= 10000000000L) / 1000000000));
        sink.putAscii((char) ('0' + (c %= 1000000000) / 100000000));
        sink.putAscii((char) ('0' + (c %= 100000000) / 10000000));
        sink.putAscii((char) ('0' + (c %= 10000000) / 1000000));
        sink.putAscii((char) ('0' + (c %= 1000000) / 100000));
        sink.putAscii((char) ('0' + (c %= 100000) / 10000));
        sink.putAscii((char) ('0' + (c %= 10000) / 1000));
        sink.putAscii((char) ('0' + (c %= 1000) / 100));
        sink.putAscii((char) ('0' + (c %= 100) / 10));
        sink.putAscii((char) ('0' + (c % 10)));
    }

    private static void appendLong16(CharSink<?> sink, long i) {
        long c;
        sink.putAscii((char) ('0' + i / 1000000000000000L));
        sink.putAscii((char) ('0' + (c = i % 1000000000000000L) / 100000000000000L));
        sink.putAscii((char) ('0' + (c %= 100000000000000L) / 10000000000000L));
        sink.putAscii((char) ('0' + (c %= 10000000000000L) / 1000000000000L));
        sink.putAscii((char) ('0' + (c %= 1000000000000L) / 100000000000L));
        sink.putAscii((char) ('0' + (c %= 100000000000L) / 10000000000L));
        sink.putAscii((char) ('0' + (c %= 10000000000L) / 1000000000));
        sink.putAscii((char) ('0' + (c %= 1000000000) / 100000000));
        sink.putAscii((char) ('0' + (c %= 100000000) / 10000000));
        sink.putAscii((char) ('0' + (c %= 10000000) / 1000000));
        sink.putAscii((char) ('0' + (c %= 1000000) / 100000));
        sink.putAscii((char) ('0' + (c %= 100000) / 10000));
        sink.putAscii((char) ('0' + (c %= 10000) / 1000));
        sink.putAscii((char) ('0' + (c %= 1000) / 100));
        sink.putAscii((char) ('0' + (c %= 100) / 10));
        sink.putAscii((char) ('0' + (c % 10)));
    }

    private static void appendLong17(CharSink<?> sink, long i) {
        long c;
        sink.putAscii((char) ('0' + i / 10000000000000000L));
        sink.putAscii((char) ('0' + (c = i % 10000000000000000L) / 1000000000000000L));
        sink.putAscii((char) ('0' + (c %= 1000000000000000L) / 100000000000000L));
        sink.putAscii((char) ('0' + (c %= 100000000000000L) / 10000000000000L));
        sink.putAscii((char) ('0' + (c %= 10000000000000L) / 1000000000000L));
        sink.putAscii((char) ('0' + (c %= 1000000000000L) / 100000000000L));
        sink.putAscii((char) ('0' + (c %= 100000000000L) / 10000000000L));
        sink.putAscii((char) ('0' + (c %= 10000000000L) / 1000000000));
        sink.putAscii((char) ('0' + (c %= 1000000000) / 100000000));
        sink.putAscii((char) ('0' + (c %= 100000000) / 10000000));
        sink.putAscii((char) ('0' + (c %= 10000000) / 1000000));
        sink.putAscii((char) ('0' + (c %= 1000000) / 100000));
        sink.putAscii((char) ('0' + (c %= 100000) / 10000));
        sink.putAscii((char) ('0' + (c %= 10000) / 1000));
        sink.putAscii((char) ('0' + (c %= 1000) / 100));
        sink.putAscii((char) ('0' + (c %= 100) / 10));
        sink.putAscii((char) ('0' + (c % 10)));
    }

    private static void appendLong18(CharSink<?> sink, long i) {
        long c;
        sink.putAscii((char) ('0' + i / 100000000000000000L));
        sink.putAscii((char) ('0' + (c = i % 100000000000000000L) / 10000000000000000L));
        sink.putAscii((char) ('0' + (c %= 10000000000000000L) / 1000000000000000L));
        sink.putAscii((char) ('0' + (c %= 1000000000000000L) / 100000000000000L));
        sink.putAscii((char) ('0' + (c %= 100000000000000L) / 10000000000000L));
        sink.putAscii((char) ('0' + (c %= 10000000000000L) / 1000000000000L));
        sink.putAscii((char) ('0' + (c %= 1000000000000L) / 100000000000L));
        sink.putAscii((char) ('0' + (c %= 100000000000L) / 10000000000L));
        sink.putAscii((char) ('0' + (c %= 10000000000L) / 1000000000));
        sink.putAscii((char) ('0' + (c %= 1000000000) / 100000000));
        sink.putAscii((char) ('0' + (c %= 100000000) / 10000000));
        sink.putAscii((char) ('0' + (c %= 10000000) / 1000000));
        sink.putAscii((char) ('0' + (c %= 1000000) / 100000));
        sink.putAscii((char) ('0' + (c %= 100000) / 10000));
        sink.putAscii((char) ('0' + (c %= 10000) / 1000));
        sink.putAscii((char) ('0' + (c %= 1000) / 100));
        sink.putAscii((char) ('0' + (c %= 100) / 10));
        sink.putAscii((char) ('0' + (c % 10)));
    }

    private static void appendLong19(CharSink<?> sink, long i) {
        long c;
        sink.putAscii((char) ('0' + i / 1000000000000000000L));
        sink.putAscii((char) ('0' + (c = i % 1000000000000000000L) / 100000000000000000L));
        sink.putAscii((char) ('0' + (c %= 100000000000000000L) / 10000000000000000L));
        sink.putAscii((char) ('0' + (c %= 10000000000000000L) / 1000000000000000L));
        sink.putAscii((char) ('0' + (c %= 1000000000000000L) / 100000000000000L));
        sink.putAscii((char) ('0' + (c %= 100000000000000L) / 10000000000000L));
        sink.putAscii((char) ('0' + (c %= 10000000000000L) / 1000000000000L));
        sink.putAscii((char) ('0' + (c %= 1000000000000L) / 100000000000L));
        sink.putAscii((char) ('0' + (c %= 100000000000L) / 10000000000L));
        sink.putAscii((char) ('0' + (c %= 10000000000L) / 1000000000));
        sink.putAscii((char) ('0' + (c %= 1000000000) / 100000000));
        sink.putAscii((char) ('0' + (c %= 100000000) / 10000000));
        sink.putAscii((char) ('0' + (c %= 10000000) / 1000000));
        sink.putAscii((char) ('0' + (c %= 1000000) / 100000));
        sink.putAscii((char) ('0' + (c %= 100000) / 10000));
        sink.putAscii((char) ('0' + (c %= 10000) / 1000));
        sink.putAscii((char) ('0' + (c %= 1000) / 100));
        sink.putAscii((char) ('0' + (c %= 100) / 10));
        sink.putAscii((char) ('0' + (c % 10)));
    }

    private static void appendLong2(CharSink<?> sink, long i) {
        sink.putAscii((char) ('0' + i / 10));
        sink.putAscii((char) ('0' + i % 10));
    }

    private static void appendLong3(CharSink<?> sink, long i) {
        long c;
        sink.putAscii((char) ('0' + i / 100));
        sink.putAscii((char) ('0' + (c = i % 100) / 10));
        sink.putAscii((char) ('0' + (c % 10)));
    }

    private static void appendLong4(CharSink<?> sink, long i) {
        long c;
        sink.putAscii((char) ('0' + i / 1000));
        sink.putAscii((char) ('0' + (c = i % 1000) / 100));
        sink.putAscii((char) ('0' + (c %= 100) / 10));
        sink.putAscii((char) ('0' + (c % 10)));
    }

    private static void appendLong5(CharSink<?> sink, long i) {
        long c;
        sink.putAscii((char) ('0' + i / 10000));
        sink.putAscii((char) ('0' + (c = i % 10000) / 1000));
        sink.putAscii((char) ('0' + (c %= 1000) / 100));
        sink.putAscii((char) ('0' + (c %= 100) / 10));
        sink.putAscii((char) ('0' + (c % 10)));
    }

    private static void appendLong6(CharSink<?> sink, long i) {
        long c;
        sink.putAscii((char) ('0' + i / 100000));
        sink.putAscii((char) ('0' + (c = i % 100000) / 10000));
        sink.putAscii((char) ('0' + (c %= 10000) / 1000));
        sink.putAscii((char) ('0' + (c %= 1000) / 100));
        sink.putAscii((char) ('0' + (c %= 100) / 10));
        sink.putAscii((char) ('0' + (c % 10)));
    }

    private static void appendLong7(CharSink<?> sink, long i) {
        long c;
        sink.putAscii((char) ('0' + i / 1000000));
        sink.putAscii((char) ('0' + (c = i % 1000000) / 100000));
        sink.putAscii((char) ('0' + (c %= 100000) / 10000));
        sink.putAscii((char) ('0' + (c %= 10000) / 1000));
        sink.putAscii((char) ('0' + (c %= 1000) / 100));
        sink.putAscii((char) ('0' + (c %= 100) / 10));
        sink.putAscii((char) ('0' + (c % 10)));
    }

    private static void appendLong8(CharSink<?> sink, long i) {
        long c;
        sink.putAscii((char) ('0' + i / 10000000));
        sink.putAscii((char) ('0' + (c = i % 10000000) / 1000000));
        sink.putAscii((char) ('0' + (c %= 1000000) / 100000));
        sink.putAscii((char) ('0' + (c %= 100000) / 10000));
        sink.putAscii((char) ('0' + (c %= 10000) / 1000));
        sink.putAscii((char) ('0' + (c %= 1000) / 100));
        sink.putAscii((char) ('0' + (c %= 100) / 10));
        sink.putAscii((char) ('0' + (c % 10)));
    }

    private static void appendLong9(CharSink<?> sink, long i) {
        long c;
        sink.putAscii((char) ('0' + i / 100000000));
        sink.putAscii((char) ('0' + (c = i % 100000000) / 10000000));
        sink.putAscii((char) ('0' + (c %= 10000000) / 1000000));
        sink.putAscii((char) ('0' + (c %= 1000000) / 100000));
        sink.putAscii((char) ('0' + (c %= 100000) / 10000));
        sink.putAscii((char) ('0' + (c %= 10000) / 1000));
        sink.putAscii((char) ('0' + (c %= 1000) / 100));
        sink.putAscii((char) ('0' + (c %= 100) / 10));
        sink.putAscii((char) ('0' + (c % 10)));
    }

    private static void appendLongHex12(CharSink<?> sink, long value) {
        appendLongHexPad(sink, hexDigits[(int) ((value >> 8) & 0xf)]);
        appendLongHex8(sink, value);
    }

    private static void appendLongHex12Pad64(CharSink<?> sink, long value) {
        sink.putAscii("000000000000");
        appendLongHex12(sink, value);
    }

    private static void appendLongHex16(CharSink<?> sink, long value) {
        sink.putAscii(hexDigits[(int) ((value >> 12) & 0xf)]);
        sink.putAscii(hexDigits[(int) ((value >> 8) & 0xf)]);
        appendLongHex8(sink, value);
    }

    private static void appendLongHex16Pad64(CharSink<?> sink, long value) {
        sink.putAscii("000000000000");
        appendLongHex16(sink, value);
    }

    private static void appendLongHex20(CharSink<?> sink, long value) {
        appendLongHexPad(sink, hexDigits[(int) ((value >> 16) & 0xf)]);
        appendLongHex16(sink, value);
    }

    private static void appendLongHex20Pad64(CharSink<?> sink, long value) {
        sink.putAscii("0000000000");
        appendLongHex20(sink, value);
    }

    private static void appendLongHex24(CharSink<?> sink, long value) {
        sink.putAscii(hexDigits[(int) ((value >> 20) & 0xf)]);
        sink.putAscii(hexDigits[(int) ((value >> 16) & 0xf)]);
        appendLongHex16(sink, value);
    }

    private static void appendLongHex24Pad64(CharSink<?> sink, long value) {
        sink.putAscii("0000000000");
        appendLongHex24(sink, value);
    }

    private static void appendLongHex28(CharSink<?> sink, long value) {
        appendLongHexPad(sink, hexDigits[(int) ((value >> 24) & 0xf)]);
        appendLongHex24(sink, value);
    }

    private static void appendLongHex28Pad64(CharSink<?> sink, long value) {
        sink.putAscii("00000000");
        appendLongHex28(sink, value);
    }

    private static void appendLongHex32(CharSink<?> sink, long value) {
        sink.putAscii(hexDigits[(int) ((value >> 28) & 0xf)]);
        sink.putAscii(hexDigits[(int) ((value >> 24) & 0xf)]);
        appendLongHex24(sink, value);
    }

    private static void appendLongHex32Pad64(CharSink<?> sink, long value) {
        sink.putAscii("00000000");
        appendLongHex32(sink, value);
    }

    private static void appendLongHex36(CharSink<?> sink, long value) {
        appendLongHexPad(sink, hexDigits[(int) ((value >> 32) & 0xf)]);
        appendLongHex32(sink, value);
    }

    private static void appendLongHex36Pad64(CharSink<?> sink, long value) {
        sink.putAscii("000000");
        appendLongHex36(sink, value);
    }

    private static void appendLongHex4(CharSink<?> sink, long value) {
        appendLongHexPad(sink, hexDigits[(int) ((value) & 0xf)]);
    }

    private static void appendLongHex40(CharSink<?> sink, long value) {
        sink.putAscii(hexDigits[(int) ((value >> 36) & 0xf)]);
        sink.putAscii(hexDigits[(int) ((value >> 32) & 0xf)]);
        appendLongHex32(sink, value);
    }

    private static void appendLongHex40Pad64(CharSink<?> sink, long value) {
        sink.putAscii("000000");
        appendLongHex40(sink, value);
    }

    private static void appendLongHex44(CharSink<?> sink, long value) {
        appendLongHexPad(sink, hexDigits[(int) ((value >> 40) & 0xf)]);
        appendLongHex40(sink, value);
    }

    private static void appendLongHex44Pad64(CharSink<?> sink, long value) {
        sink.putAscii("0000");
        appendLongHex44(sink, value);
    }

    private static void appendLongHex48(CharSink<?> sink, long value) {
        sink.putAscii(hexDigits[(int) ((value >> 44) & 0xf)]);
        sink.putAscii(hexDigits[(int) ((value >> 40) & 0xf)]);
        appendLongHex40(sink, value);
    }

    private static void appendLongHex48Pad64(CharSink<?> sink, long value) {
        sink.putAscii("0000");
        appendLongHex48(sink, value);
    }

    private static void appendLongHex4Pad64(CharSink<?> sink, long value) {
        sink.putAscii("00000000000000");
        appendLongHex4(sink, value);
    }

    private static void appendLongHex52(CharSink<?> sink, long value) {
        appendLongHexPad(sink, hexDigits[(int) ((value >> 48) & 0xf)]);
        appendLongHex48(sink, value);
    }

    private static void appendLongHex52Pad64(CharSink<?> sink, long value) {
        sink.putAscii("00");
        appendLongHex52(sink, value);
    }

    private static void appendLongHex56(CharSink<?> sink, long value) {
        sink.putAscii(hexDigits[(int) ((value >> 52) & 0xf)]);
        sink.putAscii(hexDigits[(int) ((value >> 48) & 0xf)]);
        appendLongHex48(sink, value);
    }

    private static void appendLongHex56Pad64(CharSink<?> sink, long value) {
        sink.putAscii("00");
        appendLongHex56(sink, value);
    }

    private static void appendLongHex60(CharSink<?> sink, long value) {
        appendLongHexPad(sink, hexDigits[(int) ((value >> 56) & 0xf)]);
        appendLongHex56(sink, value);
    }

    private static void appendLongHex64(CharSink<?> sink, long value) {
        sink.putAscii(hexDigits[(int) ((value >> 60) & 0xf)]);
        sink.putAscii(hexDigits[(int) ((value >> 56) & 0xf)]);
        appendLongHex56(sink, value);
    }

    private static void appendLongHex8(CharSink<?> sink, long value) {
        sink.putAscii(hexDigits[(int) ((value >> 4) & 0xf)]);
        sink.putAscii(hexDigits[(int) ((value) & 0xf)]);
    }

    private static void appendLongHex8Pad64(CharSink<?> sink, long value) {
        sink.putAscii("00000000000000");
        appendLongHex8(sink, value);
    }

    private static void appendLongHexPad(CharSink<?> sink, char hexDigit) {
        sink.putAscii('0');
        sink.putAscii(hexDigit);
    }

    private static int parseInt0(CharSequence sequence, final int p, int lim) throws NumericException {
        if (lim == p) {
            throw NumericException.instance().put("empty integer string");
        }

        final char sign = sequence.charAt(p);
        final boolean negative = sign == '-';
        int i = p;
        if (negative || sign == '+') {
            i++;
        }

        if (i >= lim) {
            throw NumericException.instance().put("empty integer string");
        }

        int digitCounter = 0;
        int val = 0;
        for (; i < lim; i++) {
            char c = sequence.charAt(i);
            if (c == '_') {
                if (digitCounter == 0) {
                    throw NumericException.instance().put("invalid integer format: ").put(sequence, p, lim);
                }
                digitCounter = 0;
            } else if (c < '0' || c > '9') {
                throw NumericException.instance().put("invalid character in integer: ").put(sequence, p, lim);
            } else {
                // val * 10 + (c - '0')
                if (val < (Integer.MIN_VALUE / 10)) {
                    throw NumericException.instance().put("integer overflow: ").put(sequence, p, lim);
                }
                int r = (val << 3) + (val << 1) - (c - '0');
                if (r > val) {
                    throw NumericException.instance().put("integer overflow: ").put(sequence, p, lim);
                }
                val = r;
                digitCounter++;
            }
        }

        if ((val == Integer.MIN_VALUE && !negative) || digitCounter == 0) {
            throw NumericException.instance().put("invalid integer format: ").put(sequence, p, lim);
        }
        return negative ? val : -val;
    }

    private static long parseLong0(CharSequence sequence, int lim) throws NumericException {
        if (lim == 0) {
            throw NumericException.instance().put("empty long string");
        }

        boolean negative = sequence.charAt(0) == '-';

        int i = 0;
        if (negative) {
            i++;
        }

        if (i >= lim) {
            throw NumericException.instance().put("empty long string");
        }

        int digitCounter = 0;
        long val = 0;
        for (; i < lim; i++) {
            int c = sequence.charAt(i);
            switch (c | 32) {
                case 'l':
                    if (i == 0 || i + 1 < lim) {
                        throw NumericException.instance().put("invalid long format: ").put(sequence, 0, lim);
                    }
                    break;
                case 127: // '_'
                    if (digitCounter == 0) {
                        throw NumericException.instance().put("invalid long format: ").put(sequence, 0, lim);
                    }
                    digitCounter = 0;
                    break;
                default:
                    if (c < '0' || c > '9') {
                        throw NumericException.instance().put("invalid character in long: ").put(sequence, 0, lim);
                    }
                    // val * 10 + (c - '0')
                    if (val < (Long.MIN_VALUE / 10)) {
                        throw NumericException.instance().put("long overflow: ").put(sequence, 0, lim);
                    }
                    long r = (val << 3) + (val << 1) - (c - '0');
                    if (r > val) {
                        throw NumericException.instance().put("long overflow: ").put(sequence, 0, lim);
                    }
                    val = r;
                    digitCounter++;
            }
        }

        if ((val == Long.MIN_VALUE && !negative) || digitCounter == 0) {
            throw NumericException.instance().put("invalid long format: ").put(sequence, 0, lim);
        }
        return negative ? val : -val;
    }

    private static void decodeDigits(char[] chars, int start, int count, long output) {
        int pos = start + count;
        if (count > 9) {
            // Split once into an 8-digit low chunk and a <=9-digit high chunk so
            // per-pair divisions are 32-bit int (avoiding 64-bit idiv on JDK 11/17).
            long hi = output / 100_000_000L;
            int lo = (int) (output - hi * 100_000_000L);
            for (int i = 0; i < 4; i++) {
                int q = lo / 100;
                int pair = DOUBLE_DIGIT_PAIRS[lo - q * 100];
                chars[--pos] = (char) (pair & 0xff);
                chars[--pos] = (char) (pair >>> 8);
                lo = q;
            }
            output = hi;
            count -= 8;
        }
        int out32 = (int) output;
        while (count > 2) {
            int q = out32 / 100;
            int pair = DOUBLE_DIGIT_PAIRS[out32 - q * 100];
            chars[--pos] = (char) (pair & 0xff);
            chars[--pos] = (char) (pair >>> 8);
            out32 = q;
            count -= 2;
        }
        if (count == 2) {
            int pair = DOUBLE_DIGIT_PAIRS[out32];
            chars[--pos] = (char) (pair & 0xff);
            chars[--pos] = (char) (pair >>> 8);
        } else if (count == 1) {
            chars[--pos] = (char) ('0' + out32);
        }
    }

    private static long decomposeAndValidate(
            double abs,
            long ieeeMantissa,
            int ieeeExponent,
            int precision,
            int scale,
            boolean lossy,
            int[] e10Scratch
    ) throws NumericException {
        long output = 0;
        if (abs < 1e7) {
            int intVal = (int) abs;
            if (intVal == abs) {
                e10Scratch[0] = 0;
                output = intVal;
            } else {
                output = shortDecimal(abs, intVal, e10Scratch);
            }
        }
        if (output == 0) {
            output = RyuDouble.d2d(ieeeMantissa, ieeeExponent, e10Scratch);
        }

        int e10 = e10Scratch[0];
        int olength = RyuDouble.decimalLength17(output);
        int decExp = e10 + olength;
        int naturalScale = Math.max(0, -e10);

        if (lossy && naturalScale > scale) {
            int excess = naturalScale - scale;
            if (excess >= olength) {
                e10Scratch[0] = 0;
                return 0L;
            }
            output /= pow10[excess];
            olength -= excess;
            e10 += excess;
            decExp = e10 + olength;
            naturalScale = scale;
        }

        if (naturalScale > scale) {
            throw NumericException.instance()
                    .put("scale overflow: ").put(naturalScale).put(" > ").put(scale);
        }

        int integerDigits = Math.max(0, decExp);
        int requiredPrecision = integerDigits + scale;
        if (requiredPrecision > precision) {
            throw NumericException.instance()
                    .put("precision overflow: ").put(requiredPrecision).put(" > ").put(precision);
        }

        e10Scratch[0] = e10 + scale;
        return output;
    }

    private static long doubleToDecimal64Slow(
            double abs,
            boolean negative,
            long ieeeMantissa,
            int ieeeExponent,
            int precision,
            int scale,
            boolean lossy
    ) throws NumericException {
        int[] scratch = tlDoubleScratch.get().e10;
        long output = decomposeAndValidate(abs, ieeeMantissa, ieeeExponent, precision, scale, lossy, scratch);
        if (output == 0L) {
            return 0L;
        }
        long unscaled = output * pow10[scratch[0]];
        return negative ? -unscaled : unscaled;
    }

    private static void doubleToDecimalSlow(
            double abs,
            boolean negative,
            long ieeeMantissa,
            int ieeeExponent,
            Decimal target,
            int precision,
            int scale,
            boolean lossy
    ) throws NumericException {
        int[] scratch = target.ryuScratch();
        long output = decomposeAndValidate(abs, ieeeMantissa, ieeeExponent, precision, scale, lossy, scratch);
        if (output == 0L) {
            target.ofZero();
            target.setScale(scale);
            return;
        }
        target.ofDigitsAndPower(output, scratch[0]);
        target.setScale(scale);
        if (negative) {
            target.negate();
        }
    }

    /**
     * Returns the shortest decimal significand of the positive, finite,
     * non-integer {@code abs} ({@code 0 < abs < 10^7}, {@code intVal == (int) abs}),
     * with its decimal exponent in {@code e10Out[0]}, when {@code abs} is the
     * double nearest to a decimal with at most 8 fractional digits. Returns 0
     * otherwise, and then leaves {@code e10Out} alone.
     * <p>
     * The result equals {@code RyuDouble.d2d()}'s at a fraction of its cost: Ryu
     * removes one digit per pass from a 17-digit interval, so a short result
     * costs it the most passes. It agrees with Ryu for these reasons:
     * <ul>
     *   <li>The check {@code m / 10^8 == abs} is exact. Both operands are exact
     *   doubles, and IEEE division rounds correctly with ties to even, which
     *   accepts the interval bounds exactly when Ryu does. So it passes exactly
     *   when the decimal {@code m * 10^-8} rounds to {@code abs}.</li>
     *   <li>Below 10^7, {@code ulp(abs) * 10^8 < 1}, so the rounding interval of
     *   {@code abs} holds at most one decimal with 8 fractional digits.</li>
     *   <li>All decimals in the interval start at the same digit position,
     *   unless the interval holds a power of ten, which then is that one
     *   decimal. So the shortest decimal in the interval, which Ryu returns,
     *   ends no later than {@code m * 10^-8} does. It is a multiple of
     *   10^-8 as well, so it is {@code m} with its trailing zeros removed.</li>
     * </ul>
     */
    private static int formatDouble(DoubleScratch scratch, double value, int scale) {
        final char[] chars = scratch.chars;
        final long doubleBits = Double.doubleToRawLongBits(value);
        long ieeeMantissa = doubleBits & SIGNIF_BIT_MASK;
        int ieeeExponent = (int) ((doubleBits & EXP_BIT_MASK) >> EXP_SHIFT);

        // NaN or Infinity
        if (ieeeExponent == 2047) {
            if (ieeeMantissa != 0) {
                chars[0] = 'N';
                chars[1] = 'a';
                chars[2] = 'N';
                return 3;
            }
            if ((doubleBits & SIGN_BIT_MASK) != 0) {
                System.arraycopy(CHARS_NEG_INF, 0, chars, 0, CHARS_NEG_INF.length);
                return CHARS_NEG_INF.length;
            }
            System.arraycopy(CHARS_INF, 0, chars, 0, CHARS_INF.length);
            return CHARS_INF.length;
        }

        final boolean negative = (doubleBits & SIGN_BIT_MASK) != 0;

        // Zero
        if (ieeeExponent == 0 && ieeeMantissa == 0) {
            int pos = 1;
            chars[1] = '0';
            chars[2] = '.';
            chars[3] = '0';
            if (negative) {
                chars[--pos] = '-';
            }
            return (pos << 8) | (4 - pos);
        }

        final double abs = Math.abs(value);
        long output = 0;
        if (abs < 1e7) {
            int intVal = (int) abs;
            if (intVal == abs) {
                // Exact integer in [1, 9_999_999]: always formats as "<int>.0"
                // regardless of scale, because decExp is in [1, 7] and olength <= decExp.
                int pos = 8;
                chars[8] = '.';
                chars[9] = '0';
                while (intVal >= 100) {
                    int q = intVal / 100;
                    int pair = DOUBLE_DIGIT_PAIRS[intVal - q * 100];
                    chars[--pos] = (char) (pair & 0xff);
                    chars[--pos] = (char) (pair >>> 8);
                    intVal = q;
                }
                if (intVal >= 10) {
                    int pair = DOUBLE_DIGIT_PAIRS[intVal];
                    chars[--pos] = (char) (pair & 0xff);
                    chars[--pos] = (char) (pair >>> 8);
                } else {
                    chars[--pos] = (char) ('0' + intVal);
                }
                if (negative) {
                    chars[--pos] = '-';
                }
                return (pos << 8) | (10 - pos);
            }
            // Short decimals, such as prices and readings, take an exact path that
            // returns what Ryu would; Ryu decomposes the rest.
            output = shortDecimal(abs, intVal, scratch.e10);
        }
        if (output == 0) {
            output = RyuDouble.d2d(ieeeMantissa, ieeeExponent, scratch.e10);
        }
        int olength = RyuDouble.decimalLength17(output);
        int decExp = scratch.e10[0] + olength;
        int digitsToWrite = olength;
        if (scale < MAX_DOUBLE_SCALE && decExp > -3 && decExp < 8) {
            // Do not decode fractional digits that the fixed-point scale will discard.
            digitsToWrite = Math.min(olength, Math.max(Math.max(scale, 1) + decExp, 0));
            if (digitsToWrite > 0 && digitsToWrite < olength) {
                output /= pow10[olength - digitsToWrite];
            }
        }
        // Decode ASCII digits into chars[5 .. 5 + digitsToWrite - 1].
        // Five leading slots accommodate the longest prefix: "-0.00".
        final int digitsStart = 5;
        decodeDigits(chars, digitsStart, digitsToWrite, output);

        int start;
        int end;
        if (decExp > 0 && decExp < 8) {
            // Fixed-point with integer and fractional parts: e.g. "1234.567".
            // Whole numbers < 1e7 already returned above, so olength > decExp here.
            // Shift the 1..7 integer digits left by one to make room for '.'.
            start = digitsStart - 1;
            for (int i = 0; i < decExp; i++) {
                chars[start + i] = chars[digitsStart + i];
            }
            chars[start + decExp] = '.';
            end = digitsStart + digitsToWrite;
        } else if (decExp <= 0 && decExp > -3) {
            // Leading-zero fixed-point: e.g. "0.00123"
            int zerosToWrite = scale < MAX_DOUBLE_SCALE
                    ? Math.min(-decExp, Math.max(scale, 1))
                    : -decExp;
            start = digitsStart;
            for (int i = 0; i < zerosToWrite; i++) {
                chars[--start] = '0';
            }
            chars[--start] = '.';
            chars[--start] = '0';
            end = digitsStart + digitsToWrite;
        } else {
            // Scientific notation: e.g. "1.23E8" or "1.0E-4"
            start = digitsStart - 1;
            chars[start] = chars[digitsStart];
            chars[digitsStart] = '.';
            if (olength > 1) {
                end = digitsStart + olength;
            } else {
                chars[digitsStart + 1] = '0';
                end = digitsStart + 2;
            }
            chars[end++] = 'E';
            int exp = decExp - 1;
            if (exp < 0) {
                chars[end++] = '-';
                exp = -exp;
            }
            if (exp >= 100) {
                int q = exp / 100;
                chars[end++] = (char) ('0' + q);
                int pair = DOUBLE_DIGIT_PAIRS[exp - q * 100];
                chars[end++] = (char) (pair >>> 8);
                chars[end++] = (char) (pair & 0xff);
            } else if (exp >= 10) {
                int pair = DOUBLE_DIGIT_PAIRS[exp];
                chars[end++] = (char) (pair >>> 8);
                chars[end++] = (char) (pair & 0xff);
            } else {
                chars[end++] = (char) ('0' + exp);
            }
        }
        if (negative) {
            chars[--start] = '-';
        }
        return (start << 8) | (end - start);
    }

    private static long shortDecimal(double abs, int intVal, int[] e10Out) {
        // abs * 1e8 < 2^50, so ulp <= 0.125 and adding 0.5 is exact at integer boundaries
        long m = (long) (abs * 1e8 + 0.5);
        if (m == 0 || (double) m / 1e8 != abs) {
            return 0;
        }
        // abs is not an integer, so m is not a multiple of 10^8 and
        // frac = m - intVal * 10^8 is in [1, 99_999_999]. Strip its trailing
        // zeros in 32-bit int arithmetic so JDK 11/17 avoid 64-bit idiv.
        int frac = (int) (m - intVal * 100_000_000L);
        int e10 = -8;
        int scalePow = 100_000_000;
        if (frac % 10_000 == 0) {
            frac /= 10_000;
            scalePow = 10_000;
            e10 += 4;
        }
        if (frac % 100 == 0) {
            frac /= 100;
            scalePow /= 100;
            e10 += 2;
        }
        if (frac % 10 == 0) {
            frac /= 10;
            scalePow /= 10;
            e10 += 1;
        }
        e10Out[0] = e10;
        return (long) intVal * scalePow + frac;
    }

    private static final class DoubleScratch {
        // Longest output is 24 chars ("-2.2250738585072014E-308"); digits start
        // at index 5, so max index is 26.
        final char[] chars = new char[32];
        final int[] e10 = new int[1];
    }

    @FunctionalInterface
    private interface LongHexAppender {
        void append(CharSink<?> sink, long value);
    }

    static {
        for (int i = 0; i < DOUBLE_DIGIT_PAIRS.length; i++) {
            DOUBLE_DIGIT_PAIRS[i] = (('0' + i / 10) << 8) | ('0' + i % 10);
        }

        pow10 = new long[20];
        pow10[0] = 1;
        for (int i = 1; i < pow10.length; i++) {
            pow10[i] = pow10[i - 1] * 10;
        }

        hexNumbers = new int[128];
        Arrays.fill(hexNumbers, -1);
        hexNumbers['0'] = 0;
        hexNumbers['1'] = 1;
        hexNumbers['2'] = 2;
        hexNumbers['3'] = 3;
        hexNumbers['4'] = 4;
        hexNumbers['5'] = 5;
        hexNumbers['6'] = 6;
        hexNumbers['7'] = 7;
        hexNumbers['8'] = 8;
        hexNumbers['9'] = 9;
        hexNumbers['A'] = 10;
        hexNumbers['a'] = 10;
        hexNumbers['B'] = 11;
        hexNumbers['b'] = 11;
        hexNumbers['C'] = 12;
        hexNumbers['c'] = 12;
        hexNumbers['D'] = 13;
        hexNumbers['d'] = 13;
        hexNumbers['E'] = 14;
        hexNumbers['e'] = 14;
        hexNumbers['F'] = 15;
        hexNumbers['f'] = 15;
    }

    static {
        final LongHexAppender a4 = Numbers::appendLongHex4;
        longHexAppender[0] = a4;
        longHexAppender[1] = a4;
        longHexAppender[2] = a4;
        longHexAppender[3] = a4;
        longHexAppender[4] = a4;

        final LongHexAppender a8 = Numbers::appendLongHex8;
        longHexAppender[5] = a8;
        longHexAppender[6] = a8;
        longHexAppender[7] = a8;
        longHexAppender[8] = a8;

        LongHexAppender a12 = Numbers::appendLongHex12;
        longHexAppender[9] = a12;
        longHexAppender[10] = a12;
        longHexAppender[11] = a12;
        longHexAppender[12] = a12;

        LongHexAppender a16 = Numbers::appendLongHex16;
        longHexAppender[13] = a16;
        longHexAppender[14] = a16;
        longHexAppender[15] = a16;
        longHexAppender[16] = a16;

        LongHexAppender a20 = Numbers::appendLongHex20;
        longHexAppender[17] = a20;
        longHexAppender[18] = a20;
        longHexAppender[19] = a20;
        longHexAppender[20] = a20;

        LongHexAppender a24 = Numbers::appendLongHex24;
        longHexAppender[21] = a24;
        longHexAppender[22] = a24;
        longHexAppender[23] = a24;
        longHexAppender[24] = a24;

        LongHexAppender a28 = Numbers::appendLongHex28;
        longHexAppender[25] = a28;
        longHexAppender[26] = a28;
        longHexAppender[27] = a28;
        longHexAppender[28] = a28;

        LongHexAppender a32 = Numbers::appendLongHex32;
        longHexAppender[29] = a32;
        longHexAppender[30] = a32;
        longHexAppender[31] = a32;
        longHexAppender[32] = a32;

        LongHexAppender a36 = Numbers::appendLongHex36;
        longHexAppender[33] = a36;
        longHexAppender[34] = a36;
        longHexAppender[35] = a36;
        longHexAppender[36] = a36;

        LongHexAppender a40 = Numbers::appendLongHex40;
        longHexAppender[37] = a40;
        longHexAppender[38] = a40;
        longHexAppender[39] = a40;
        longHexAppender[40] = a40;

        LongHexAppender a44 = Numbers::appendLongHex44;
        longHexAppender[41] = a44;
        longHexAppender[42] = a44;
        longHexAppender[43] = a44;
        longHexAppender[44] = a44;

        LongHexAppender a48 = Numbers::appendLongHex48;
        longHexAppender[45] = a48;
        longHexAppender[46] = a48;
        longHexAppender[47] = a48;
        longHexAppender[48] = a48;

        LongHexAppender a52 = Numbers::appendLongHex52;
        longHexAppender[49] = a52;
        longHexAppender[50] = a52;
        longHexAppender[51] = a52;
        longHexAppender[52] = a52;

        LongHexAppender a56 = Numbers::appendLongHex56;
        longHexAppender[53] = a56;
        longHexAppender[54] = a56;
        longHexAppender[55] = a56;
        longHexAppender[56] = a56;

        LongHexAppender a60 = Numbers::appendLongHex60;
        longHexAppender[57] = a60;
        longHexAppender[58] = a60;
        longHexAppender[59] = a60;
        longHexAppender[60] = a60;

        LongHexAppender a64 = Numbers::appendLongHex64;
        longHexAppender[61] = a64;
        longHexAppender[62] = a64;
        longHexAppender[63] = a64;
        longHexAppender[64] = a64;
    }

    static {
        final LongHexAppender a4 = Numbers::appendLongHex4Pad64;
        longHexAppenderPad64[0] = a4;
        longHexAppenderPad64[1] = a4;
        longHexAppenderPad64[2] = a4;
        longHexAppenderPad64[3] = a4;
        longHexAppenderPad64[4] = a4;

        final LongHexAppender a8 = Numbers::appendLongHex8Pad64;
        longHexAppenderPad64[5] = a8;
        longHexAppenderPad64[6] = a8;
        longHexAppenderPad64[7] = a8;
        longHexAppenderPad64[8] = a8;

        LongHexAppender a12 = Numbers::appendLongHex12Pad64;
        longHexAppenderPad64[9] = a12;
        longHexAppenderPad64[10] = a12;
        longHexAppenderPad64[11] = a12;
        longHexAppenderPad64[12] = a12;

        LongHexAppender a16 = Numbers::appendLongHex16Pad64;
        longHexAppenderPad64[13] = a16;
        longHexAppenderPad64[14] = a16;
        longHexAppenderPad64[15] = a16;
        longHexAppenderPad64[16] = a16;

        LongHexAppender a20 = Numbers::appendLongHex20Pad64;
        longHexAppenderPad64[17] = a20;
        longHexAppenderPad64[18] = a20;
        longHexAppenderPad64[19] = a20;
        longHexAppenderPad64[20] = a20;

        LongHexAppender a24 = Numbers::appendLongHex24Pad64;
        longHexAppenderPad64[21] = a24;
        longHexAppenderPad64[22] = a24;
        longHexAppenderPad64[23] = a24;
        longHexAppenderPad64[24] = a24;

        LongHexAppender a28 = Numbers::appendLongHex28Pad64;
        longHexAppenderPad64[25] = a28;
        longHexAppenderPad64[26] = a28;
        longHexAppenderPad64[27] = a28;
        longHexAppenderPad64[28] = a28;

        LongHexAppender a32 = Numbers::appendLongHex32Pad64;
        longHexAppenderPad64[29] = a32;
        longHexAppenderPad64[30] = a32;
        longHexAppenderPad64[31] = a32;
        longHexAppenderPad64[32] = a32;

        LongHexAppender a36 = Numbers::appendLongHex36Pad64;
        longHexAppenderPad64[33] = a36;
        longHexAppenderPad64[34] = a36;
        longHexAppenderPad64[35] = a36;
        longHexAppenderPad64[36] = a36;

        LongHexAppender a40 = Numbers::appendLongHex40Pad64;
        longHexAppenderPad64[37] = a40;
        longHexAppenderPad64[38] = a40;
        longHexAppenderPad64[39] = a40;
        longHexAppenderPad64[40] = a40;

        LongHexAppender a44 = Numbers::appendLongHex44Pad64;
        longHexAppenderPad64[41] = a44;
        longHexAppenderPad64[42] = a44;
        longHexAppenderPad64[43] = a44;
        longHexAppenderPad64[44] = a44;

        LongHexAppender a48 = Numbers::appendLongHex48Pad64;
        longHexAppenderPad64[45] = a48;
        longHexAppenderPad64[46] = a48;
        longHexAppenderPad64[47] = a48;
        longHexAppenderPad64[48] = a48;

        LongHexAppender a52 = Numbers::appendLongHex52Pad64;
        longHexAppenderPad64[49] = a52;
        longHexAppenderPad64[50] = a52;
        longHexAppenderPad64[51] = a52;
        longHexAppenderPad64[52] = a52;

        LongHexAppender a56 = Numbers::appendLongHex56Pad64;
        longHexAppenderPad64[53] = a56;
        longHexAppenderPad64[54] = a56;
        longHexAppenderPad64[55] = a56;
        longHexAppenderPad64[56] = a56;

        LongHexAppender a60 = Numbers::appendLongHex60;
        longHexAppenderPad64[57] = a60;
        longHexAppenderPad64[58] = a60;
        longHexAppenderPad64[59] = a60;
        longHexAppenderPad64[60] = a60;

        LongHexAppender a64 = Numbers::appendLongHex64;
        longHexAppenderPad64[61] = a64;
        longHexAppenderPad64[62] = a64;
        longHexAppenderPad64[63] = a64;
        longHexAppenderPad64[64] = a64;
    }
}
