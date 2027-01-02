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

package io.questdb.client.test.cutlass.qwp.client.sf.cursor;

import io.questdb.client.cutlass.qwp.client.GlobalSymbolDictionary;
import io.questdb.client.cutlass.qwp.client.sf.cursor.AckWatermark;
import io.questdb.client.cutlass.qwp.client.sf.cursor.CursorSendEngine;
import io.questdb.client.cutlass.qwp.protocol.QwpConstants;
import io.questdb.client.std.MemoryTag;
import io.questdb.client.std.Unsafe;
import org.junit.Assert;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;

import java.nio.file.Path;

import static io.questdb.client.test.tools.TestUtils.assertMemoryLeak;

public class RecoveredFrameAnalysisTest {

    @Rule
    public final TemporaryFolder temporaryFolder = TemporaryFolder.builder().assureDeletion().build();

    @Test
    public void testAckedGapFollowedByUnackedDeltaGapCannotBeHiddenByLaterFullFrame() throws Exception {
        assertMemoryLeak(() -> {
            Path slot = temporaryFolder.newFolder("qwp-acked-then-unacked-gap").toPath();
            try (CursorSendEngine writer = new CursorSendEngine(slot.toString(), 4_096)) {
                // fsn 0: acked committed frame with deltaStart=2 (gap behind ack watermark)
                appendDeltaFrame(writer, false, new byte[]{2, 0});
                // fsn 1: unacked committed frame with deltaStart=3 (will replay before fsn 2)
                appendDeltaFrame(writer, false, new byte[]{3, 0});
                // fsn 2: unacked full-dict frame (deltaStart=0, count=1, "a")
                appendDeltaFrame(writer, false, new byte[]{0, 1, 1, 'a'});
            }
            try (AckWatermark watermark = AckWatermark.open(slot.toString())) {
                Assert.assertNotNull(watermark);
                watermark.write(0L);
            }

            try (CursorSendEngine recovered = new CursorSendEngine(slot.toString(), 4_096)) {
                Assert.assertEquals(0L, recovered.ackedFsn());
                GlobalSymbolDictionary symbols = new GlobalSymbolDictionary();
                Assert.assertEquals("unacked delta gap after acked gap must stay unreplayable",
                        -1L, recovered.addRecoveredSymbolsTo(0, symbols));
                Assert.assertEquals(0, symbols.size());
            }
        });
    }

    @Test
    public void testDeferredShortFullDictAfterTailGapPreservesBaselineAndAllowsLaterDelta() throws Exception {
        assertMemoryLeak(() -> {
            Path slot = temporaryFolder.newFolder("qwp-short-full-dict-tail-reset").toPath();
            try (CursorSendEngine writer = new CursorSendEngine(slot.toString(), 4_096)) {
                // fsn 0: committed frame defining ids 0..1 ("a", "b")
                appendDeltaFrame(writer, false, new byte[]{0, 2, 1, 'a', 1, 'b'});
                // fsn 1: unacked deferred gap (deltaStart=10)
                appendDeltaFrame(writer, true, new byte[]{10, 0});
                // fsn 2: deferred full-dict frame shorter than committedCoverage (deltaStart=0, count=1, "a")
                appendDeltaFrame(writer, true, new byte[]{0, 1, 1, 'a'});
                // fsn 3: deferred delta continuing at committedCoverage (deltaStart=2, count=1, "c")
                appendDeltaFrame(writer, true, new byte[]{2, 1, 1, 'c'});
            }

            try (CursorSendEngine recovered = new CursorSendEngine(slot.toString(), 4_096)) {
                Assert.assertTrue("tail continuing from committedCoverage after short reset must be detected",
                        recovered.hasRecoveredTailSymbols());
                Assert.assertEquals(3L, recovered.recoveredTailCoverage());
                GlobalSymbolDictionary symbols = new GlobalSymbolDictionary();
                Assert.assertEquals(2L, recovered.addRecoveredSymbolsTo(0, symbols));
                Assert.assertEquals(3L, recovered.addRecoveredTailSymbolsTo(symbols));
                Assert.assertEquals(3, symbols.size());
                Assert.assertEquals("c", symbols.getSymbol(2));
            }
        });
    }

    @Test
    public void testMalformedDeferredFullDictAfterUnackedGapIsRejectedByPass1() throws Exception {
        assertMemoryLeak(() -> {
            Path slot = temporaryFolder.newFolder("qwp-malformed-deferred-tail").toPath();
            try (CursorSendEngine writer = new CursorSendEngine(slot.toString(), 4_096)) {
                // fsn 0: intact committed frame ("a")
                appendDeltaFrame(writer, false, new byte[]{0, 1, 1, 'a'});
                // fsn 1: unacked deferred gap frame (deltaStart=10, count=0)
                appendDeltaFrame(writer, true, new byte[]{10, 0});
                // fsn 2: deferred full-dict frame claiming huge deltaCount (127) with truncated entries
                appendDeltaFrame(writer, true, new byte[]{0, 127, 1, 'x'});
            }

            try (CursorSendEngine recovered = new CursorSendEngine(slot.toString(), 4_096)) {
                Assert.assertFalse("malformed deferred tail must not be reported as recoverable tail symbols",
                        recovered.hasRecoveredTailSymbols());
                Assert.assertEquals(1L, recovered.recoveredTailCoverage());
                GlobalSymbolDictionary symbols = new GlobalSymbolDictionary();
                Assert.assertEquals(1L, recovered.addRecoveredSymbolsTo(0, symbols));
                Assert.assertEquals(1, symbols.size());
                Assert.assertEquals("a", symbols.getSymbol(0));
            }
        });
    }

    @Test
    public void testMultipleAckedDeltaGapsEndingAtAckedFsnAreRepairedByLaterFullFrame() throws Exception {
        assertMemoryLeak(() -> {
            Path slot = temporaryFolder.newFolder("qwp-multi-acked-gap-boundary").toPath();
            try (CursorSendEngine writer = new CursorSendEngine(slot.toString(), 4_096)) {
                // fsn 0: acked gap (< ackedFsn)
                appendDeltaFrame(writer, false, new byte[]{2, 0});
                // fsn 1: acked gap at exact boundary (fsn == ackedFsn)
                appendDeltaFrame(writer, false, new byte[]{3, 0});
                // fsn 2: unacked full-dict frame (deltaStart=0, count=1, "a")
                appendDeltaFrame(writer, false, new byte[]{0, 1, 1, 'a'});
            }
            try (AckWatermark watermark = AckWatermark.open(slot.toString())) {
                Assert.assertNotNull(watermark);
                watermark.write(1L);
            }

            try (CursorSendEngine recovered = new CursorSendEngine(slot.toString(), 4_096)) {
                Assert.assertEquals(1L, recovered.ackedFsn());
                GlobalSymbolDictionary symbols = new GlobalSymbolDictionary();
                Assert.assertEquals("second acked gap at fsn == ackedFsn must remain repairable",
                        1L, recovered.addRecoveredSymbolsTo(0, symbols));
                Assert.assertEquals(1, symbols.size());
                Assert.assertEquals("a", symbols.getSymbol(0));
            }
        });
    }

    @Test
    public void testTruncatedSymbolBytesMarkRecoveredDeltaAsGap() throws Exception {
        assertMalformedDeltaMarksGap(new byte[]{0, 1, 3, 'x'});
    }

    @Test
    public void testUnterminatedDeltaCountMarksRecoveredDeltaAsGap() throws Exception {
        assertMalformedDeltaMarksGap(new byte[]{0, (byte) 0x80});
    }

    @Test
    public void testUnterminatedDeltaStartMarksRecoveredDeltaAsGap() throws Exception {
        assertMalformedDeltaMarksGap(new byte[]{(byte) 0x80});
    }

    @Test
    public void testUnterminatedSymbolLengthMarksRecoveredDeltaAsGap() throws Exception {
        assertMalformedDeltaMarksGap(new byte[]{0, 1, (byte) 0x80});
    }

    private static void appendDeltaFrame(CursorSendEngine writer, boolean isDeferred, byte[] deltaSection) {
        int payloadLen = QwpConstants.HEADER_SIZE + deltaSection.length;
        long payload = Unsafe.malloc(payloadLen, MemoryTag.NATIVE_DEFAULT);
        try {
            Unsafe.getUnsafe().setMemory(payload, payloadLen, (byte) 0);
            Unsafe.getUnsafe().putInt(payload, QwpConstants.MAGIC_MESSAGE);
            byte flags = QwpConstants.FLAG_DELTA_SYMBOL_DICT;
            if (isDeferred) {
                flags |= QwpConstants.FLAG_DEFER_COMMIT;
            }
            Unsafe.getUnsafe().putByte(payload + QwpConstants.HEADER_OFFSET_FLAGS, flags);
            for (int i = 0; i < deltaSection.length; i++) {
                Unsafe.getUnsafe().putByte(payload + QwpConstants.HEADER_SIZE + i, deltaSection[i]);
            }
            writer.appendBlocking(payload, payloadLen);
        } finally {
            Unsafe.free(payload, payloadLen, MemoryTag.NATIVE_DEFAULT);
        }
    }

    private void assertMalformedDeltaMarksGap(byte[] deltaSection) throws Exception {
        assertMemoryLeak(() -> {
            Path slot = temporaryFolder.newFolder("qwp-malformed-recovery").toPath();
            int payloadLen = QwpConstants.HEADER_SIZE + deltaSection.length;
            long payload = Unsafe.malloc(payloadLen, MemoryTag.NATIVE_DEFAULT);
            try {
                Unsafe.getUnsafe().setMemory(payload, payloadLen, (byte) 0);
                Unsafe.getUnsafe().putInt(payload, QwpConstants.MAGIC_MESSAGE);
                Unsafe.getUnsafe().putByte(
                        payload + QwpConstants.HEADER_OFFSET_FLAGS,
                        QwpConstants.FLAG_DELTA_SYMBOL_DICT);
                for (int i = 0; i < deltaSection.length; i++) {
                    Unsafe.getUnsafe().putByte(payload + QwpConstants.HEADER_SIZE + i, deltaSection[i]);
                }
                try (CursorSendEngine writer = new CursorSendEngine(slot.toString(), 4_096)) {
                    Assert.assertEquals(0L, writer.appendBlocking(payload, payloadLen));
                }
            } finally {
                Unsafe.free(payload, payloadLen, MemoryTag.NATIVE_DEFAULT);
            }

            try (CursorSendEngine recovered = new CursorSendEngine(slot.toString(), 4_096)) {
                GlobalSymbolDictionary symbols = new GlobalSymbolDictionary();
                Assert.assertEquals("malformed recovered delta must be fail-clean",
                        -1L, recovered.addRecoveredSymbolsTo(0, symbols));
                Assert.assertEquals("malformed delta must not recover partial symbols", 0, symbols.size());
                Assert.assertEquals("the malformed frame must be visited during recovery",
                        1L, recovered.recoveryFramesVisited());
            }
        });
    }
}
