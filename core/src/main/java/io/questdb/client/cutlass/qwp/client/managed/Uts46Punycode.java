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

import java.text.Normalizer;

/**
 * Zero-dependency RFC 3492 + Unicode 16.0 UTS #46 + RFC 5892 CONTEXTJ + RFC 5893 Bidi validator
 * for lowercase ASCII DNS hostnames containing {@code xn--} punycode A-labels.
 * <p>
 * Packed range tables mirror Rust {@code url::Host::parse} ({@code idna} 1.1.0, Unicode 16.0)
 * for UTS #46 validity, leading combining marks, RFC 5892 CONTEXTJ, and RFC 5893 Bidi across
 * JDK 11+; canonical NFC checking uses {@link Normalizer}.
 */
final class Uts46Punycode {

    // Base64-VLQ delta-encoded [start, end] inclusive range pairs (5 payload bits + bit 5 continue).
    private static final int[] BIDI_AN_RANGES = decodeRanges("gzBJCBgtGAkp7BJHJ3Ie");
    private static final int[] BIDI_RTL_RANGES = decodeRanges(
            "+tBACADADAKaFFUADACAOACtBjBCCDF8CQBIBLTDACde4CMAPqBKBFAEXFAKAEAIOCYGACKGfRpBp38BQxVAtsCFDACrBCBE" +
            "ADWCnCJIxBSCBGgBFZGanB3BFTDuBQDCCCcLIIII/BhBkBHLK1BLVDaGZIDNGxCoC4DyBIpBnBFgBWJBxHpBEADBRF5BnBJV" +
            "MIXRFDnBbVWqg2BkGDIzChBIAFJFByYjCtC8B"
    );
    private static final int[] VALID_RANGES = decodeRanges(
            "hFGCACBCACBFBEAEAYAIgBCACACACACACACACACACACACACACACACACACACACACACACACACAEACBCACACAEACACACADACACA" +
            "CACACACACACACACACACACACACACACACACACACACADACACACADACADAEBFADAECDADACACADACBCADAEACADCCGLACACACACA" +
            "CACACBCACACACACACACACACBFAEACACACACACACACACACACACACACACACACACACACACACACACACACACACACACGDADBCAFACA" +
            "CACACgDKeHBG6CDAEICfCACACACAECTAciBJACACACACACACACACACACACACAEADACADB0BvBCACACACACACACACACACACAC" +
            "ACACACACACICACACACACACACACACACACACACACACACACACACACACACACACACACACADACACACACACACBCACACACACACACACAC" +
            "ACACACACACACACACACACACACACACACACACACACACACACACACACACACACACACACACACACACACACACACAqBtBCCDCC2BJaFFSV" +
            "C3CFjDCvBD6BDkDP6BDwBDOCbDACKGfIqCC0DJjBCHDBDVCGCAEDDIDBDDJAJDDYDCCFFBDVCGCADADBDACEFBDCEALAKQLC" +
            "CICCCVCGCBCEDJCCCCDAQDDLIGCCCHDBDVCGCBCEDIDBDCICIEDRLBCFECCDEBCACBEBECELFEECCDDAHAPUGMCCCWCPDICC" +
            "CDIBCCCBDDDJIVCCCWCJCEDICCCDIBGCCDDJCCNMCCCyBCCCFFPDZCCCREXCICADGEAFFCACHHJDCNxBCGFcmBBCACECXCAC" +
            "LCJDECACGCJFBhBLC1BCDCDCDCDCDCLCCFBCAGGCQCDCDCDCDCDCLCCCOCMmB/ExBrBChDDnHCDDGCACDDoBCDDgBCDDGCAC" +
            "DDOC4BCDDiCDfEZH1CL/TCbE4CIVKXKTNMCCCBNzBDnBDJHJHKGJH4CIqBGlCLeCLFLFAEpBDEMrBFZHKE9BDgCCcDKHJHND" +
            "tBDLVsCClFJ7BEOEyBLA2BHJqBGrBEAMATAdMChBmB/BCACACACACACACACACACACACACACACACACACACACACACACACACACA" +
            "CACACACACACACACACACACACACACACACACACACACACACACACACACACACACACACACACACACACACACACACACACACACACACACACA" +
            "CEDBCACACACACACACACACACACACACACACACACACACACACACACACACACACACACACACACACACACACACACACACACACACACACACA" +
            "CACACIJFLHJHJFLHJHJACACACACACACA0BBFAQAKCEBJCCDPAWBDACECLEAJCDADDCACHEMCGiCHCYPgBUAEAMADBGBEACAC" +
            "ACAFAMAHDGFxBCCECBF7EDAD3HD+HXKhFgpBCmDEkDC2EDpExBvBCAEBCACACAFACBCFGACACACACACACACACACACACACACA" +
            "CACACACACACACACACACACACACACACACACACACACACACACACACACACACACACACACACACACACHCACDCAGsBCAGAD3BJAPXKGCG" +
            "CGCGCGCGCGCGC9DjBZCDCyCvIACyBCAEEC1CDBDBC+CHqBhDBPlCLPpCHwBAhMskcE2BK7KWACACACACACACACACACACACAC" +
            "ACACACACACACACACACACSCACACACACACACACACACACACACACAD5CJhBCACACACACACACCCACACACACACACACACACACACACAC" +
            "ACACACACACACACACACACACACACACACACACACHCACADACACACACDCACBCACCCACACACACACACACACACAGAGACACACACACACAC" +
            "AFACADACACACACACACACAbBDyBEJH3BJlCJLHzDMdEtCCKFgBC2BKNDJDmDZbLFDFDFKGCGCrBFICB1CtBDJHj9KNWFwBzwI" +
            "BCACBLACACBDC1HA0EgBsLRhCB3BHuBChBPWBtBAtMLCZCSCBCODNjB6DGCFsBE3CCMEAwBtBjEcEwBQbFjBKdGqBGdCkBFN" +
            "zC1DDJvBjBFnBJzBMAoBKCOCGCBEzBN2JKVLHZAgEFDACrBCBEADWCnCJIxBSCBGgBEaGanB3BFTDxBCBGHCCCcDCFJIII/B" +
            "hBmBFLK1BEcDaGZIDNGxCoC4DyBItBJJHPacJBxGeCpBCCDBRFJIiBtBJpBXZnBbVWKtCFjBK9BCEOYIJH0BCRJmBK/CCTMR" +
            "CuB/BGCACDCOCKH6BGJHDCHDBDVCGCBCECJDBDCDAHAGGDGEEMJCADAClBCJCADACDCJCBJBe7CCEfnCJJnF1BDlBjBkCMJH" +
            "MU5BHJHTdaDOFW6F7BlEyBNHDADHCBCdCBDLKJnCHDtBDKcnCJyCOoCIJ3CH5ChBPJHICsBCNLcEfDVCNqCGCBCrBEACBCIJ" +
            "JHFCBCkBCBCFIJHrBFJ3HYIQCoBEc2CAQxBO6cnDuDCEMjGtyCiDOvhBRVL68DGmS61G5Bn2B4RIeCJFwCCJHdDFLlCLJCGC" +
            "UGSxN5BnH6BhBYtBqCF4BIQhCEMGK1mHqBfiDyD+vIDCGCBCiJQAeCDAPDJrMloCqDGMEIIJDDh7D1GlBCEzNHWQQQtBDWKz" +
            "D9B1HLmBD0BINJ/BHpBWlC7DTNTN2CKYokBrUQECOxiBeHF2GGCQDGCBCElDAxDsBENDJFBhKeS5BGAxOpB3GqBFAhGeCVJB" +
            "hHGCDCBCOCkGDPsCpBFJFByYjCtC8BzNBvIrBFjDNODOCOCkBWEgBAhBZEiBCc5BZhDF7E4eEQEME5GHLFAQLF3BJJHnBJdD" +
            "LFBPIoB3KJNDMEKE4BCAFPDLFJIyEC7CLAmgB/2pBhB9oEDt0FDwpHQtTjtEq6EGppI"
    );
    private static final int[] MARK_RANGES = decodeRanges(
            "gY/BDAEICf0IGoIsBCACBCBCApCKxBURAmDGDFDBCDkBAfa8CK7BIKAZDCICCCEsBC8BIrBXCgB3BCCRCGLBeC5BACGDBDCK" +
            "ALBbADC5BACEFBDCEAfBEAMC5BACHCCCCVBXFCC5BACGDBDCICLBfA8BEECCDKApBE4BACGCCCDIBMBeC5BACGCCCDIBMBQA" +
            "ND4BBCGCCCDKALBeCnCAFFCACHTB+BADGNHjDADIMGqCBcACACAFByBBCAGGCCCBGFCDCDCDCDCDCLCCKAlDTYDFCCCDGEDO" +
            "LCALDgWCzdDdCeBfBjCdKAoFBjBA3DLFL8GE6BJCcDAxBtBDLVEwBQnBINCfM5BNxBT5ECCUFAHADCnG/BxWgB//CCuEAhDf" +
            "rRFqDB1udDCJhBBxCBxIAEAFAYEFA0CBzBRbROAnBHaMtBDwBNlBAkCNNAJBuBCzBACCDBGBCAqBEGBtHHCBx5TAiYPueAjH" +
            "A2EEn0BCCBGDpBCFAmFB+RDiCE+JBuCFnCKyBD7DC2BOqBADBLDuBKIA+BClBNRBtBANCxBNJDCB9CLHADA+ELWD4BBCGDBD" +
            "CKALBDGEEkCICADACDCECAPBzCRYAyCTsHGDIcBzCQrDMmDOhIO2HFCBDDCACBuEGDGEAdJpBGCDJAKKvBPnGHoGHCHzCVCN" +
            "7DFEACBCGCAjCECBCE8KDKBCAxBGEEYAmnFAHOpmLRhuCE8BG5gBAC2BIDyCAMBslTBizEtBDW/QEEFJHDGfD1EC89B2BFxB" +
            "JAPAXECOxqBGCQDGCBCElDAhFG4LA+BD9PD/HB0HADAIBGA7OGuDG"
    );
    private static final int[] VIRAMA_RANGES = decodeRanges(
            "tqCAgEAgEAgEAgEAgEAgEAgEAuDBRA9DAwDAgEAqGA1FB62BBfA+EAuUAkHAmDBnCBssEAn0eAmBA4EAvEAtDA2JA3HAyyXA" +
            "nwBAqBAPA6BA6DBsEA1DA1FAjDAhECyDAgEA9HAgEA3DA1DAuIAkIBiFA0CATAyCAmNAlIByCAqNBtvQA"
    );
    private static final int[] JT_L_RANGES = decodeRanges("yjqBA7yYAKApRArWA");
    private static final int[] JT_R_RANGES = decodeRanges(
            "ixBDCACAGDWApBCVRnBADICACADBCAZBhBAFEFAKACACADAeAMCQBFACBEBnGAGBCALACCPACBGSMAcCCADBHAswgCACACBE" +
            "ELAEADALAyEACCEADACBCAYD2LAgNAxDAhBAgBB/BCDBDAFBGA"
    );
    private static final int[] JT_D_RANGES = decodeRanges(
            "gxBAGACACEFMCGCBkBBKOTlBCBKACACBpBCDATCGDCICACACBgBKEODDCADCDFrCgB3CEDACJCALACDDAeADECARJGBDFCO/" +
            "5DAZ4CPhBCA28jBxBvyYEPDCECCLDyEACAECCBCADAdBzKgBCAgNBCBpDCCQNCdDDLvBACBFADBCBCADAGA4q2BhB"
    );
    private static final int[] JT_T_RANGES = decodeRanges(
            "gY/BDAEICf0IGoIsBCACBCBCApCKxBURAmDGDFDBCDkBAfa8CK7BIKAZDCICCCEsBC8BIrBXCf4BACAFHFAEGLBeA7BAFDJA" +
            "VBbADB6BAFBFBDCEAfBEAMB6BAFECBFAVBXFCA7BADACDJAIBMBfA+BANAzBAEA4BACCGCCDIBMBeA7BADAHAGBVBdB6BBFD" +
            "JAVBeApCAICCA7CADGNHjDADIMGqCBcACACA4BBCAGECACCCBGFCDCDCDCDCDCLCCKAnDDCFCBDBaBFCRDOADBHAQAgWCzdC" +
            "eBfBfBkCGJADKKAoFBjBA3DCFBKAHC8GBDA7BACGCACADHHJDAxBtBDLVDxBACECAGApBINBhBDDBCC5BACBEACC7BHDB5EC" +
            "CMCGFAHAEBnG/BxWgB//CCuEAhDfrRDsDB1udDCJhBBxCBxIAEAFAaBGA4EBbROAnBHaKvBCxBADDDBoBAkCFDBDBNAJAwBA" +
            "0BACCDBGBCArBBJAvHADAFAx5TAiYPueAjHA2EEn0BCCBGDpBCFAmFB+RDiCE+JBuCFnCKyBD8DA3BOqBADBLCyBDDBIA+BC" +
            "lBECH/BANB1BILDDAgDCDACBHADA+EAEHWB6BBEAmBGEEnCFOACACAPB2CHDCCAYA1CFCAFBCBvHDHBCBcB2CHDACBrDACAD" +
            "FCAmDACADDCEkIICBhIBCAFAxEDDBFAhBJpBFDDJAKFDCvBMCBnGACCCAqGGCFCAzCVDGCBCB7DFEACBCGCApCBEACA8KBMB" +
            "1BEGACAYAmnFAHOpmLLEChuCE8BG5gBAgCDyCA5lTBizEtBDWhRCSHDGfD1EC89B2BFxBJAPAXECOxqBGCQDGCBCElDAhFG4" +
            "LA+BD9PD/HB0HADAIBGA7OGuDH"
    );

    private Uts46Punycode() {
    }

    /**
     * Validates a lowercase RFC-1123 ASCII hostname that contains at least one {@code xn--}
     * punycode label against RFC 3492 canonical round-trip, UTS #46 validity, NFC normalization,
     * RFC 5892 Appendix A.1/A.2 (CONTEXTJ), and RFC 5893 (CheckBidi).
     */
    static boolean isValidPunycodeDomain(String lowerHost) {
        int labelCount = 1;
        for (int i = 0, n = lowerHost.length(); i < n; i++) {
            if (lowerHost.charAt(i) == '.') {
                labelCount++;
            }
        }
        int[][] decodedLabels = new int[labelCount][];
        int[] decodedLens = new int[labelCount];
        boolean isBidiDomain = false;

        int idx = 0;
        int start = 0;
        int hostLen = lowerHost.length();
        while (true) {
            int dot = lowerHost.indexOf('.', start);
            int end = dot < 0 ? hostLen : dot;
            String label = lowerHost.substring(start, end);
            if (label.startsWith("xn--")) {
                int[] out = decodeAndValidateAlabel(label.substring(4));
                if (out == null) {
                    return false;
                }
                decodedLabels[idx] = out;
                decodedLens[idx] = out.length;
                if (!isBidiDomain && labelTriggersBidi(out)) {
                    isBidiDomain = true;
                }
            } else {
                int[] ascii = new int[label.length()];
                for (int j = 0; j < ascii.length; j++) {
                    ascii[j] = label.charAt(j);
                }
                decodedLabels[idx] = ascii;
                decodedLens[idx] = ascii.length;
            }
            idx++;
            if (dot < 0) {
                break;
            }
            start = dot + 1;
        }

        if (isBidiDomain) {
            for (int i = 0; i < labelCount; i++) {
                if (!isValidBidiLabel(decodedLabels[i], decodedLens[i])) {
                    return false;
                }
            }
        }
        return true;
    }

    private static int[] decodeAndValidateAlabel(String encoded) {
        if (encoded.isEmpty() || encoded.length() > 59) {
            return null;
        }
        int delim = encoded.lastIndexOf('-');
        if (delim == 0) {
            // RFC 3492 encoder only emits '-' when at least one basic ASCII character precedes it.
            return null;
        }
        int[] buf = new int[encoded.length()];
        int outLen = 0;
        int pos = 0;
        if (delim > 0) {
            for (int j = 0; j < delim; j++) {
                buf[outLen++] = encoded.charAt(j);
            }
            pos = delim + 1;
        }
        int n = 128;
        int i = 0;
        int bias = 72;
        boolean hasNonAscii = false;
        while (pos < encoded.length()) {
            int oldi = i;
            int w = 1;
            for (int k = 36; ; k += 36) {
                if (pos >= encoded.length()) {
                    return null;
                }
                int digit = decodePunycodeDigit(encoded.charAt(pos++));
                if (digit < 0 || digit > (Integer.MAX_VALUE - i) / w) {
                    return null;
                }
                i += digit * w;
                int t = k <= bias ? 1 : (k >= bias + 26 ? 26 : k - bias);
                if (digit < t) {
                    break;
                }
                if (w > Integer.MAX_VALUE / (36 - t)) {
                    return null;
                }
                w *= (36 - t);
            }
            int nextLen = outLen + 1;
            bias = adaptPunycodeBias(i - oldi, nextLen, oldi == 0);
            int deltaN = i / nextLen;
            if (deltaN > 0x10FFFF - n) {
                return null;
            }
            n += deltaN;
            i %= nextLen;
            if (!inRanges(VALID_RANGES, n)) {
                return null;
            }
            System.arraycopy(buf, i, buf, i + 1, outLen - i);
            buf[i] = n;
            outLen = nextLen;
            i++;
            hasNonAscii = true;
        }
        if (!hasNonAscii) {
            return null;
        }
        // Label must not begin with a Unicode combining mark (UTS #46 / RFC 5891 §4.2.3.2).
        if (inRanges(MARK_RANGES, buf[0])) {
            return null;
        }
        // Exact RFC 5892 Appendix A.1/A.2 (CONTEXTJ) for ZWNJ (U+200C) and ZWJ (U+200D).
        for (int j = 0; j < outLen; j++) {
            int cp = buf[j];
            if (cp == 0x200D) {
                if (j == 0 || !inRanges(VIRAMA_RANGES, buf[j - 1])) {
                    return null;
                }
            } else if (cp == 0x200C) {
                if (!isValidZwnjContext(buf, outLen, j)) {
                    return null;
                }
            }
        }
        if (!Normalizer.isNormalized(new String(buf, 0, outLen), Normalizer.Form.NFC)) {
            return null;
        }
        if (!encoded.equals(encodePunycode(buf, outLen))) {
            return null;
        }
        int[] exact = new int[outLen];
        System.arraycopy(buf, 0, exact, 0, outLen);
        return exact;
    }

    /**
     * RFC 5892 Appendix A.1: ZWNJ (U+200C) is valid iff immediately preceded by a Virama
     * ({@code ccc == 9}) OR matched by {@code (Joining_Type:{L,D})(Joining_Type:T)* U+200C
     * (Joining_Type:T)*(Joining_Type:{R,D})}.
     */
    private static boolean isValidZwnjContext(int[] buf, int len, int j) {
        if (j > 0 && inRanges(VIRAMA_RANGES, buf[j - 1])) {
            return true;
        }
        int left = j - 1;
        while (left >= 0 && inRanges(JT_T_RANGES, buf[left])) {
            left--;
        }
        if (left < 0 || (!inRanges(JT_L_RANGES, buf[left]) && !inRanges(JT_D_RANGES, buf[left]))) {
            return false;
        }
        int right = j + 1;
        while (right < len && inRanges(JT_T_RANGES, buf[right])) {
            right++;
        }
        return right < len && (inRanges(JT_R_RANGES, buf[right]) || inRanges(JT_D_RANGES, buf[right]));
    }

    private static byte bidiClass(int cp) {
        if (inRanges(BIDI_RTL_RANGES, cp)) {
            return Character.DIRECTIONALITY_RIGHT_TO_LEFT;
        }
        if (inRanges(BIDI_AN_RANGES, cp)) {
            return Character.DIRECTIONALITY_ARABIC_NUMBER;
        }
        byte dir = Character.getDirectionality(cp);
        if (dir == Character.DIRECTIONALITY_UNDEFINED) {
            return inRanges(MARK_RANGES, cp)
                    ? Character.DIRECTIONALITY_NONSPACING_MARK
                    : Character.DIRECTIONALITY_LEFT_TO_RIGHT;
        }
        return dir;
    }

    private static boolean labelTriggersBidi(int[] cps) {
        for (int i = 0; i < cps.length; i++) {
            int cp = cps[i];
            if (inRanges(BIDI_RTL_RANGES, cp) || inRanges(BIDI_AN_RANGES, cp)) {
                return true;
            }
        }
        return false;
    }

    /**
     * RFC 5893 §2 Bidi Rule for every label in a Bidi domain.
     */
    private static boolean isValidBidiLabel(int[] cps, int len) {
        if (len == 0) {
            return false;
        }
        byte first = bidiClass(cps[0]);
        if (first == Character.DIRECTIONALITY_RIGHT_TO_LEFT
                || first == Character.DIRECTIONALITY_RIGHT_TO_LEFT_ARABIC) {
            boolean hasEn = false;
            boolean hasAn = false;
            int lastNonNsm = -1;
            for (int i = 0; i < len; i++) {
                byte d = bidiClass(cps[i]);
                if (d == Character.DIRECTIONALITY_EUROPEAN_NUMBER) {
                    hasEn = true;
                } else if (d == Character.DIRECTIONALITY_ARABIC_NUMBER) {
                    hasAn = true;
                } else if (d != Character.DIRECTIONALITY_RIGHT_TO_LEFT
                        && d != Character.DIRECTIONALITY_RIGHT_TO_LEFT_ARABIC
                        && d != Character.DIRECTIONALITY_EUROPEAN_NUMBER_SEPARATOR
                        && d != Character.DIRECTIONALITY_COMMON_NUMBER_SEPARATOR
                        && d != Character.DIRECTIONALITY_EUROPEAN_NUMBER_TERMINATOR
                        && d != Character.DIRECTIONALITY_OTHER_NEUTRALS
                        && d != Character.DIRECTIONALITY_BOUNDARY_NEUTRAL
                        && d != Character.DIRECTIONALITY_NONSPACING_MARK) {
                    return false;
                }
                if (d != Character.DIRECTIONALITY_NONSPACING_MARK) {
                    lastNonNsm = i;
                }
            }
            if (hasEn && hasAn) {
                return false;
            }
            if (lastNonNsm < 0) {
                return false;
            }
            byte end = bidiClass(cps[lastNonNsm]);
            return end == Character.DIRECTIONALITY_RIGHT_TO_LEFT
                    || end == Character.DIRECTIONALITY_RIGHT_TO_LEFT_ARABIC
                    || end == Character.DIRECTIONALITY_EUROPEAN_NUMBER
                    || end == Character.DIRECTIONALITY_ARABIC_NUMBER;
        }
        if (first == Character.DIRECTIONALITY_LEFT_TO_RIGHT) {
            int lastNonNsm = -1;
            for (int i = 0; i < len; i++) {
                byte d = bidiClass(cps[i]);
                if (d != Character.DIRECTIONALITY_LEFT_TO_RIGHT
                        && d != Character.DIRECTIONALITY_EUROPEAN_NUMBER
                        && d != Character.DIRECTIONALITY_EUROPEAN_NUMBER_SEPARATOR
                        && d != Character.DIRECTIONALITY_COMMON_NUMBER_SEPARATOR
                        && d != Character.DIRECTIONALITY_EUROPEAN_NUMBER_TERMINATOR
                        && d != Character.DIRECTIONALITY_OTHER_NEUTRALS
                        && d != Character.DIRECTIONALITY_BOUNDARY_NEUTRAL
                        && d != Character.DIRECTIONALITY_NONSPACING_MARK) {
                    return false;
                }
                if (d != Character.DIRECTIONALITY_NONSPACING_MARK) {
                    lastNonNsm = i;
                }
            }
            if (lastNonNsm < 0) {
                return false;
            }
            byte end = bidiClass(cps[lastNonNsm]);
            return end == Character.DIRECTIONALITY_LEFT_TO_RIGHT
                    || end == Character.DIRECTIONALITY_EUROPEAN_NUMBER;
        }
        return false;
    }

    private static boolean inRanges(int[] ranges, int cp) {
        int lo = 0;
        int hi = (ranges.length >>> 1) - 1;
        while (lo <= hi) {
            int mid = (lo + hi) >>> 1;
            int start = ranges[mid << 1];
            int end = ranges[(mid << 1) | 1];
            if (cp < start) {
                hi = mid - 1;
            } else if (cp > end) {
                lo = mid + 1;
            } else {
                return true;
            }
        }
        return false;
    }

    private static int[] decodeRanges(String encoded) {
        // Count VLQ values (each terminal byte has bit 5 == 0).
        int count = 0;
        for (int i = 0, n = encoded.length(); i < n; i++) {
            if ((b64Val(encoded.charAt(i)) & 32) == 0) {
                count++;
            }
        }
        int[] out = new int[count];
        int outIdx = 0;
        int prev = 0;
        int pos = 0;
        int len = encoded.length();
        while (pos < len) {
            int deltaStart = 0;
            int shift = 0;
            while (true) {
                int v = b64Val(encoded.charAt(pos++));
                deltaStart |= (v & 31) << shift;
                if ((v & 32) == 0) {
                    break;
                }
                shift += 5;
            }
            int span = 0;
            shift = 0;
            while (true) {
                int v = b64Val(encoded.charAt(pos++));
                span |= (v & 31) << shift;
                if ((v & 32) == 0) {
                    break;
                }
                shift += 5;
            }
            int start = prev + deltaStart;
            int end = start + span;
            out[outIdx++] = start;
            out[outIdx++] = end;
            prev = end;
        }
        return out;
    }

    private static int b64Val(char c) {
        if (c >= 'A' && c <= 'Z') {
            return c - 'A';
        }
        if (c >= 'a' && c <= 'z') {
            return (c - 'a') + 26;
        }
        if (c >= '0' && c <= '9') {
            return (c - '0') + 52;
        }
        return c == '+' ? 62 : 63;
    }

    private static int decodePunycodeDigit(char c) {
        if (c >= 'a' && c <= 'z') {
            return c - 'a';
        }
        if (c >= '0' && c <= '9') {
            return (c - '0') + 26;
        }
        return -1;
    }

    private static char encodePunycodeDigit(int d) {
        return (char) (d < 26 ? ('a' + d) : ('0' + (d - 26)));
    }

    private static int adaptPunycodeBias(int delta, int numPoints, boolean firstTime) {
        delta = firstTime ? delta / 700 : delta >>> 1;
        delta += delta / numPoints;
        int k = 0;
        while (delta > 455) { // ((36 - 1) * 26) / 2
            delta /= 35;
            k += 36;
        }
        return k + ((36 * delta) / (delta + 38));
    }

    private static String encodePunycode(int[] input, int len) {
        StringBuilder out = new StringBuilder(63);
        int b = 0;
        for (int j = 0; j < len; j++) {
            if (input[j] < 0x80) {
                out.append((char) input[j]);
                b++;
            }
        }
        int h = b;
        if (b > 0) {
            out.append('-');
        }
        int n = 128;
        int delta = 0;
        int bias = 72;
        while (h < len) {
            int m = Integer.MAX_VALUE;
            for (int j = 0; j < len; j++) {
                if (input[j] >= n && input[j] < m) {
                    m = input[j];
                }
            }
            if ((m - n) > (Integer.MAX_VALUE - delta) / (h + 1)) {
                return null;
            }
            delta += (m - n) * (h + 1);
            n = m;
            for (int j = 0; j < len; j++) {
                int c = input[j];
                if (c < n) {
                    if (++delta < 0) {
                        return null;
                    }
                } else if (c == n) {
                    int q = delta;
                    for (int k = 36; ; k += 36) {
                        int t = k <= bias ? 1 : (k >= bias + 26 ? 26 : k - bias);
                        if (q < t) {
                            out.append(encodePunycodeDigit(q));
                            break;
                        }
                        int rem = (q - t) % (36 - t);
                        out.append(encodePunycodeDigit(t + rem));
                        q = (q - t) / (36 - t);
                    }
                    bias = adaptPunycodeBias(delta, h + 1, h == b);
                    delta = 0;
                    h++;
                }
            }
            delta++;
            n++;
        }
        return out.toString();
    }
}
