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

package io.questdb.client.test.cutlass.qwp.client;

import io.questdb.client.LineSenderSchemaException;
import io.questdb.client.Sender;
import io.questdb.client.cairo.ColumnType;
import io.questdb.client.cutlass.line.LineSenderException;
import io.questdb.client.cutlass.qwp.client.QwpWebSocketSender;
import io.questdb.client.cutlass.qwp.client.WebSocketResponse;
import io.questdb.client.cutlass.qwp.protocol.QwpConstants;
import io.questdb.client.cutlass.qwp.protocol.QwpSchemaProtocol;
import io.questdb.client.std.Rnd;
import io.questdb.client.test.cutlass.qwp.websocket.TestWebSocketServer;
import io.questdb.client.test.tools.TestUtils;
import org.junit.Assert;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.File;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;

import static io.questdb.client.test.tools.TestUtils.assertMemoryLeak;

/**
 * Fast randomized state-machine fuzz test for schema-aware QWP senders paired
 * with retries, schema evolution, disconnects, ACK backpressure, transactions,
 * symbol-dictionary recycling, and store-and-forward disk recovery.
 * <p>
 * Drives the real {@link QwpWebSocketSender}, {@code CursorSendEngine} (mmap
 * {@code sf_dir}), {@code CursorWebSocketSendLoop}, and
 * {@code QwpSchemaCoordinator} against an in-process {@link TestWebSocketServer}
 * that models {@code FLAG_DEFER_COMMIT} transaction semantics, evolving
 * per-table schemas, and strict per-connection delta symbol dictionaries.
 * <p>
 * Oracle invariants:
 * <ol>
 *   <li>Every committed row lands on the server with exact values (deduplicated
 *       by {@code row_id} across SF replays).</li>
 *   <li>No row rejected by {@link LineSenderSchemaException}, cancelled by
 *       {@link Sender#cancelRow()}, or discarded by {@link Sender#reset()} ever
 *       appears in any committed frame.</li>
 *   <li>Delta symbol dictionary updates have zero gaps across reconnects,
 *       recycles, and SF reopen recovery.</li>
 *   <li>In {@code strict} mode, invalid rows are rejected locally and wire types
 *       match the table's schema contract without falling back to legacy.</li>
 * </ol>
 */
public class QwpSchemaSfFuzzTest {
    private static final Logger LOG = LoggerFactory.getLogger(QwpSchemaSfFuzzTest.class);
    private static final int RUNS = Integer.getInteger("questdb.fuzz.runs", 20);
    private static final long[] TTL_CHOICES = {50L, 1_000L, Long.MAX_VALUE};
    private static final int[] AUTO_FLUSH_CHOICES = {1, 3, 7, Integer.MAX_VALUE};
    private static final String[] TABLES = {"t0", "t1"};
    private static final int[] T0_STAGES = {
            ColumnType.INT,
            ColumnType.LONG,
            ColumnType.DOUBLE,
            ColumnType.VARCHAR
    };
    private static final int[] T1_STAGES = {
            ColumnType.UUID,
            ColumnType.VARCHAR
    };

    @Rule
    public final TemporaryFolder temporaryFolder = TemporaryFolder.builder().assureDeletion().build();

    @Test
    public void testSchemaAwareRetriesAndStoreAndForwardFuzz() throws Exception {
        assertMemoryLeak(() -> {
            Long s0 = Long.getLong("questdb.fuzz.seed0");
            Long s1 = Long.getLong("questdb.fuzz.seed1");
            Rnd rnd = (s0 != null && s1 != null)
                    ? TestUtils.generateRandom(LOG, s0, s1)
                    : TestUtils.generateRandom(LOG);
            for (int run = 0; run < RUNS; run++) {
                runSingleFuzzIteration(rnd, run);
            }
        });
    }

    private void runSingleFuzzIteration(Rnd rnd, int run) throws Exception {
        String mode = rnd.nextBoolean() ? "auto" : "strict";
        String[] txModes = {"off", "on", "strict"};
        String txMode = txModes[rnd.nextInt(txModes.length)];
        boolean isStrictTx = "strict".equals(txMode);
        boolean isTransactional = !"off".equals(txMode);
        boolean isRollbackSupported = rnd.nextBoolean();
        long ttlMillis = TTL_CHOICES[rnd.nextInt(TTL_CHOICES.length)];
        boolean isSfEnabled = rnd.nextInt(4) != 0;
        int autoFlushRows = AUTO_FLUSH_CHOICES[rnd.nextInt(AUTO_FLUSH_CHOICES.length)];
        boolean isT1InitiallyMissing = rnd.nextBoolean();
        int dictResetThreshold = rnd.nextInt(3) == 0 ? 8 : 100_000;
        int steps = 35 + rnd.nextInt(35);
        String runDesc = "run=" + run + " mode=" + mode + " tx=" + txMode
                + " rollbackSupported=" + isRollbackSupported
                + " ttl=" + ttlMillis + " sf=" + isSfEnabled + " autoFlush=" + autoFlushRows
                + " t1Missing=" + isT1InitiallyMissing + " dictReset=" + dictResetThreshold;

        File sfDir = isSfEnabled ? temporaryFolder.newFolder("qwp-schema-sf-fuzz-" + run) : null;
        FuzzSchemaHandler handler = new FuzzSchemaHandler(isT1InitiallyMissing, rnd.nextBoolean(), isRollbackSupported);
        try (TestWebSocketServer server = new TestWebSocketServer(handler)) {
            server.setAdvertiseSchema(true);
            server.setRollbackSupported(isRollbackSupported);
            server.setAdvertisedMaxUncommittedRows(10_000);
            server.start();
            Assert.assertTrue(runDesc + " server failed to start", server.awaitStart(5, TimeUnit.SECONDS));

            Map<Long, ExpectedRow> committedRows = new HashMap<>();
            List<ExpectedRow> deferredRows = new ArrayList<>();
            List<ExpectedRow> bufferedRows = new ArrayList<>();
            Set<Long> mustNotAppear = new HashSet<>();
            AtomicLong nextRowId = new AtomicLong(1L);
            AtomicLong clock = new AtomicLong(0L);

            Sender sender = openSender(
                    server.getPort(), sfDir, mode, txMode, ttlMillis, autoFlushRows, dictResetThreshold, clock
            );
            try {
                for (int step = 0; step < steps; step++) {
                    int op = rnd.nextInt(100);
                    if (op < 42) {
                        String table = rnd.nextBoolean() ? "t0" : "t1";
                        int serverStage = handler.getStage(table);
                        boolean isMissing = handler.isMissing(table);
                        long rowId = nextRowId.getAndIncrement();
                        String sym = "sym_" + rnd.nextInt(40);
                        writeValidRowWithRetry(
                                sender, table, rowId, sym, serverStage, isMissing, isT1InitiallyMissing,
                                mode, isTransactional, rnd, bufferedRows, deferredRows, committedRows, mustNotAppear
                        );
                    } else if (op < 54) {
                        String table = rnd.nextBoolean() ? "t0" : "t1";
                        long rowId = nextRowId.getAndIncrement();
                        String sym = "sym_" + rnd.nextInt(40);
                        int stageBefore = handler.getStage(table);
                        boolean isMissingBefore = handler.isMissing(table);
                        writeInvalidRow(
                                sender, table, rowId, sym, stageBefore, isMissingBefore, isT1InitiallyMissing,
                                mode, isTransactional, runDesc, bufferedRows, deferredRows, committedRows, mustNotAppear
                        );
                    } else if (op < 62) {
                        String table = rnd.nextBoolean() ? "t0" : "t1";
                        long rowId = nextRowId.getAndIncrement();
                        mustNotAppear.add(rowId);
                        long fsnBefore = globalPublishedFsn(sender);
                        try {
                            sender.table(table).longColumn("row_id", rowId).symbol("sym", "cancelled");
                            sender.cancelRow();
                        } catch (LineSenderSchemaException e) {
                            if (e.getReason() == LineSenderSchemaException.Reason.SCHEMA_UNAVAILABLE) {
                                Assert.assertEquals(runDesc + " SCHEMA_UNAVAILABLE in auto mode", "strict", mode);
                            }
                        }
                        if (globalPublishedFsn(sender) > fsnBefore) {
                            onSenderPublished(sender, isTransactional, bufferedRows, deferredRows, committedRows);
                        }
                    } else if (op < 74) {
                        sender.flush();
                        commitPending(bufferedRows, deferredRows, committedRows);
                    } else if (op < 79) {
                        // rollback() discards buffered rows and, in transactional mode, deferred rows too.
                        discardRows(bufferedRows, mustNotAppear);
                        if (isTransactional) {
                            discardRows(deferredRows, mustNotAppear);
                        }
                        sender.rollback();
                    } else if (op < 84) {
                        // reset() discards buffered rows, and in strict mode (or transaction=on with
                        // server rollback support) also discards deferred rows already sent.
                        discardRows(bufferedRows, mustNotAppear);
                        if (isStrictTx || (isTransactional && isRollbackSupported)) {
                            discardRows(deferredRows, mustNotAppear);
                        }
                        sender.reset();
                    } else if (op < 89) {
                        int jump = rnd.nextInt(3);
                        if (jump == 0) {
                            clock.addAndGet(TimeUnit.MILLISECONDS.toNanos(50L));
                        } else if (jump == 1) {
                            clock.addAndGet(TimeUnit.MILLISECONDS.toNanos(1_001L));
                        } else if (ttlMillis < Long.MAX_VALUE / 1_000_000L) {
                            clock.addAndGet(TimeUnit.MILLISECONDS.toNanos(ttlMillis) + 1L);
                        } else {
                            clock.addAndGet(TimeUnit.DAYS.toNanos(1));
                        }
                    } else if (op < 94) {
                        if (rnd.nextInt(4) == 0) {
                            handler.scheduleInvalidateAll();
                        } else {
                            String table = rnd.nextBoolean() ? "t0" : "t1";
                            handler.evolveSchema(table, rnd.nextBoolean());
                        }
                    } else if (op < 97) {
                        int fault = rnd.nextInt(3);
                        if (fault == 0) {
                            server.dropAllConnections();
                        } else if (fault == 1) {
                            handler.setUnavailableDescribeRemaining(1 + rnd.nextInt(2));
                        } else {
                            // Hold ACKs, publish a frame, advance backlog clock past 250 ms so
                            // QwpSendBacklog.isBacklogged() genuinely flips true, then write another row.
                            handler.setHoldAcks(true);
                            long probeId = nextRowId.getAndIncrement();
                            writeValidRowWithRetry(
                                    sender, "t0", probeId, "sym_hold_" + (probeId % 40),
                                    handler.getStage("t0"), false, isT1InitiallyMissing,
                                    mode, isTransactional, rnd, bufferedRows, deferredRows, committedRows, mustNotAppear
                            );
                            sender.flush();
                            commitPending(bufferedRows, deferredRows, committedRows);
                            clock.addAndGet(TimeUnit.MILLISECONDS.toNanos(300L));

                            long rowId = nextRowId.getAndIncrement();
                            writeValidRowWithRetry(
                                    sender, "t0", rowId, "sym_backlogged_" + (rowId % 40),
                                    handler.getStage("t0"), false, isT1InitiallyMissing,
                                    mode, isTransactional, rnd, bufferedRows, deferredRows, committedRows, mustNotAppear
                            );
                            sender.flush();
                            commitPending(bufferedRows, deferredRows, committedRows);
                            handler.releaseAcks();
                        }
                    } else if (isSfEnabled) {
                        // Guarantee genuinely unacked frames sit in sf_dir before close + reopen.
                        handler.setHoldAcks(true);
                        long rowId = nextRowId.getAndIncrement();
                        writeValidRowWithRetry(
                                sender, "t0", rowId, "sym_sf_" + (rowId % 40),
                                handler.getStage("t0"), false, isT1InitiallyMissing,
                                mode, isTransactional, rnd, bufferedRows, deferredRows, committedRows, mustNotAppear
                        );
                        if (isStrictTx && rnd.nextBoolean()) {
                            // Uncommitted strict close discards pending & deferred rows (writing
                            // a rollback barrier / VERSION_ROLLBACK segment when needed).
                            discardRows(bufferedRows, mustNotAppear);
                            discardRows(deferredRows, mustNotAppear);
                        } else {
                            sender.flush();
                            commitPending(bufferedRows, deferredRows, committedRows);
                        }
                        sender.close();
                        handler.setHoldAcks(false);
                        handler.setUnavailableDescribeRemaining(0);
                        sender = openSender(
                                server.getPort(), sfDir, mode, txMode, ttlMillis, autoFlushRows,
                                dictResetThreshold, clock
                        );
                    }
                }

                // Heal all faults, commit remaining buffered/deferred rows, and drain.
                handler.setUnavailableDescribeRemaining(0);
                handler.releaseAcks();
                sender.flush();
                commitPending(bufferedRows, deferredRows, committedRows);
                Assert.assertTrue(runDesc + " sender.drain() timed out", sender.drain(15_000));
                sender.close();
                sender = null;

                handler.verifyAllCommittedFrames(runDesc, mode, committedRows, mustNotAppear);
            } finally {
                if (sender != null) {
                    sender.close();
                }
            }
        }
    }

    private static void discardRows(List<ExpectedRow> rows, Set<Long> mustNotAppear) {
        for (int i = 0, n = rows.size(); i < n; i++) {
            mustNotAppear.add(rows.get(i).rowId);
        }
        rows.clear();
    }

    private static long globalPublishedFsn(Sender sender) {
        QwpWebSocketSender ws = (QwpWebSocketSender) sender;
        return ws.getFsnEpochBaseForTesting() + ws.getCursorEngineForTesting().publishedFsn();
    }

    private static void onSenderPublished(
            Sender sender,
            boolean isTransactional,
            List<ExpectedRow> bufferedRows,
            List<ExpectedRow> deferredRows,
            Map<Long, ExpectedRow> committedRows
    ) {
        QwpWebSocketSender ws = (QwpWebSocketSender) sender;
        if (isTransactional && ws.hasDeferredMessagesForTesting()) {
            deferredRows.addAll(bufferedRows);
            bufferedRows.clear();
        } else {
            commitPending(bufferedRows, deferredRows, committedRows);
        }
    }

    private static void commitPending(
            List<ExpectedRow> bufferedRows,
            List<ExpectedRow> deferredRows,
            Map<Long, ExpectedRow> committedRows
    ) {
        for (int i = 0, n = deferredRows.size(); i < n; i++) {
            ExpectedRow row = deferredRows.get(i);
            committedRows.put(row.rowId, row);
        }
        deferredRows.clear();
        for (int i = 0, n = bufferedRows.size(); i < n; i++) {
            ExpectedRow row = bufferedRows.get(i);
            committedRows.put(row.rowId, row);
        }
        bufferedRows.clear();
    }

    private static Sender openSender(
            int port,
            File sfDir,
            String mode,
            String txMode,
            long ttlMillis,
            int autoFlushRows,
            int dictResetThreshold,
            AtomicLong clock
    ) {
        StringBuilder cfg = new StringBuilder();
        cfg.append("ws::addr=localhost:").append(port)
                .append(";schema_mode=").append(mode)
                .append(";schema_ttl_millis=").append(ttlMillis)
                .append(";schema_wait_millis=150")
                .append(";transaction=").append(txMode)
                .append(";auto_flush_rows=").append(autoFlushRows)
                .append(";auto_flush_bytes=0;auto_flush_interval=off")
                .append(";symbol_dict_reset_threshold=").append(dictResetThreshold)
                .append(";symbol_dict_reset_max_wait_millis=50")
                .append(";reconnect_initial_backoff_millis=5;reconnect_max_backoff_millis=25")
                .append(";close_flush_timeout_millis=0;");
        if (sfDir != null) {
            cfg.append("sf_dir=").append(sfDir.getAbsolutePath()).append(";sender_id=fuzz;");
        }
        Sender sender = Sender.fromConfig(cfg.toString());
        QwpWebSocketSender ws = (QwpWebSocketSender) sender;
        ws.setNanoClockForTesting(clock::get);
        ws.setBacklogNanoClockForTesting(clock::get);
        return sender;
    }

    private static void writeValidRowWithRetry(
            Sender sender,
            String table,
            long rowId,
            String sym,
            int serverStage,
            boolean isMissing,
            boolean isT1InitiallyMissing,
            String mode,
            boolean isTransactional,
            Rnd rnd,
            List<ExpectedRow> bufferedRows,
            List<ExpectedRow> deferredRows,
            Map<Long, ExpectedRow> committedRows,
            Set<Long> mustNotAppear
    ) {
        int valueStage = isMissing ? 0 : (rnd.nextBoolean() ? serverStage : 0);
        for (int attempt = 0; attempt < 2; attempt++) {
            long fsnBefore = globalPublishedFsn(sender);
            try {
                // Start row first so any pre-row schema-refresh flush is detected cleanly
                // separately from an atNow() auto-flush of the new row itself.
                sender.table(table);
                long fsnAfterTable = globalPublishedFsn(sender);
                if (fsnAfterTable > fsnBefore) {
                    onSenderPublished(sender, isTransactional, bufferedRows, deferredRows, committedRows);
                }
                ExpectedRow row = populateAndCommitRow(
                        sender, table, rowId, sym, valueStage, serverStage, isMissing, isT1InitiallyMissing
                );
                long fsnAfterAtNow = globalPublishedFsn(sender);
                bufferedRows.add(row);
                if (fsnAfterAtNow > fsnAfterTable) {
                    onSenderPublished(sender, isTransactional, bufferedRows, deferredRows, committedRows);
                }
                return;
            } catch (LineSenderSchemaException e) {
                if (globalPublishedFsn(sender) > fsnBefore) {
                    onSenderPublished(sender, isTransactional, bufferedRows, deferredRows, committedRows);
                }
                if (e.getReason() == LineSenderSchemaException.Reason.SCHEMA_CHANGED && attempt == 0) {
                    continue;
                }
                if (e.getReason() == LineSenderSchemaException.Reason.SCHEMA_UNAVAILABLE) {
                    Assert.assertEquals("SCHEMA_UNAVAILABLE must not surface in auto mode", "strict", mode);
                }
                mustNotAppear.add(rowId);
                return;
            } catch (LineSenderException e) {
                if (globalPublishedFsn(sender) > fsnBefore) {
                    onSenderPublished(sender, isTransactional, bufferedRows, deferredRows, committedRows);
                }
                Assert.assertEquals("legacy column type mismatch must not occur in strict mode: " + e, "auto", mode);
                Assert.assertTrue("unexpected LineSenderException: " + e,
                        e.getMessage() != null && e.getMessage().contains("Column type mismatch"));
                mustNotAppear.add(rowId);
                return;
            }
        }
        mustNotAppear.add(rowId);
    }

    private static ExpectedRow populateAndCommitRow(
            Sender sender,
            String table,
            long rowId,
            String sym,
            int valueStage,
            int serverStage,
            boolean isMissing,
            boolean isT1InitiallyMissing
    ) {
        if ("t0".equals(table)) {
            int colType = T0_STAGES[valueStage];
            if (colType == ColumnType.INT) {
                int intVal = (int) (rowId % 10_000L);
                sender.longColumn("row_id", rowId).symbol("sym", sym).longColumn("v", intVal).atNow();
                return ExpectedRow.t0Numeric(table, rowId, sym, intVal, serverStage);
            }
            if (colType == ColumnType.LONG) {
                long longVal = 3_000_000_000L + rowId;
                sender.longColumn("row_id", rowId).symbol("sym", sym).longColumn("v", longVal).atNow();
                return ExpectedRow.t0Numeric(table, rowId, sym, longVal, serverStage);
            }
            if (colType == ColumnType.DOUBLE) {
                double dblVal = rowId + 0.5;
                sender.longColumn("row_id", rowId).symbol("sym", sym).doubleColumn("v", dblVal).atNow();
                return ExpectedRow.t0Floating(table, rowId, sym, dblVal, serverStage);
            }
            String textVal = "t0_str_" + rowId;
            sender.longColumn("row_id", rowId).symbol("sym", sym).stringColumn("v", textVal).atNow();
            return ExpectedRow.text(table, rowId, sym, textVal);
        }

        if (isMissing || T1_STAGES[valueStage] == ColumnType.UUID) {
            UUID uuid = uuidFor(rowId);
            String uuidStr = uuid.toString();
            sender.longColumn("row_id", rowId).symbol("sym", sym).stringColumn("v", uuidStr).atNow();
            boolean isMustEncodeAsUuid = !isT1InitiallyMissing && serverStage == 0;
            return ExpectedRow.uuid(table, rowId, sym, uuid, isMustEncodeAsUuid);
        }
        String textVal = "t1_str_" + rowId;
        sender.longColumn("row_id", rowId).symbol("sym", sym).stringColumn("v", textVal).atNow();
        return ExpectedRow.text(table, rowId, sym, textVal);
    }

    private static void writeInvalidRow(
            Sender sender,
            String table,
            long rowId,
            String sym,
            int serverStage,
            boolean isMissing,
            boolean isT1InitiallyMissing,
            String mode,
            boolean isTransactional,
            String runDesc,
            List<ExpectedRow> bufferedRows,
            List<ExpectedRow> deferredRows,
            Map<Long, ExpectedRow> committedRows,
            Set<Long> mustNotAppear
    ) {
        boolean isMustRejectInStrict = "t0".equals(table)
                ? serverStage <= 2
                : (!isT1InitiallyMissing && !isMissing && serverStage == 0);
        long fsnBefore = globalPublishedFsn(sender);
        try {
            sender.table(table);
            long fsnAfterTable = globalPublishedFsn(sender);
            if (fsnAfterTable > fsnBefore) {
                onSenderPublished(sender, isTransactional, bufferedRows, deferredRows, committedRows);
            }
            ExpectedRow accepted;
            if ("t0".equals(table)) {
                if (serverStage == 0) {
                    long overflow = 3_000_000_000L + rowId;
                    sender.longColumn("row_id", rowId).symbol("sym", sym).longColumn("v", overflow).atNow();
                    accepted = ExpectedRow.t0Numeric(table, rowId, sym, overflow, serverStage);
                } else if (serverStage == 1) {
                    double frac = rowId + 0.25;
                    sender.longColumn("row_id", rowId).symbol("sym", sym).doubleColumn("v", frac).atNow();
                    accepted = ExpectedRow.t0Floating(table, rowId, sym, frac, serverStage);
                } else if (serverStage == 2) {
                    String bad = "bad_num_" + rowId;
                    sender.longColumn("row_id", rowId).symbol("sym", sym).stringColumn("v", bad).atNow();
                    accepted = ExpectedRow.text(table, rowId, sym, bad);
                } else {
                    String text = "v_" + rowId;
                    sender.longColumn("row_id", rowId).symbol("sym", sym).stringColumn("v", text).atNow();
                    accepted = ExpectedRow.text(table, rowId, sym, text);
                }
            } else if (!isMissing && serverStage == 0) {
                String badUuid = "not-a-uuid-" + rowId;
                sender.longColumn("row_id", rowId).symbol("sym", sym).stringColumn("v", badUuid).atNow();
                accepted = ExpectedRow.text(table, rowId, sym, badUuid);
            } else {
                String text = "t1_v_" + rowId;
                sender.longColumn("row_id", rowId).symbol("sym", sym).stringColumn("v", text).atNow();
                accepted = ExpectedRow.text(table, rowId, sym, text);
            }
            if (isMustRejectInStrict && "strict".equals(mode)) {
                Assert.fail(runDesc + " strict mode accepted invalid row_id=" + rowId
                        + " on table=" + table + " at stage=" + serverStage);
            }
            bufferedRows.add(accepted);
            if (globalPublishedFsn(sender) > fsnAfterTable) {
                onSenderPublished(sender, isTransactional, bufferedRows, deferredRows, committedRows);
            }
        } catch (LineSenderSchemaException e) {
            if (globalPublishedFsn(sender) > fsnBefore) {
                onSenderPublished(sender, isTransactional, bufferedRows, deferredRows, committedRows);
            }
            if (e.getReason() == LineSenderSchemaException.Reason.SCHEMA_UNAVAILABLE) {
                Assert.assertEquals(runDesc + " SCHEMA_UNAVAILABLE in auto mode", "strict", mode);
            }
            mustNotAppear.add(rowId);
        } catch (LineSenderException e) {
            if (globalPublishedFsn(sender) > fsnBefore) {
                onSenderPublished(sender, isTransactional, bufferedRows, deferredRows, committedRows);
            }
            Assert.assertEquals(runDesc + " legacy column type mismatch in strict mode: " + e, "auto", mode);
            Assert.assertTrue("unexpected LineSenderException: " + e,
                    e.getMessage() != null && e.getMessage().contains("Column type mismatch"));
            mustNotAppear.add(rowId);
        }
    }

    private static UUID uuidFor(long rowId) {
        return new UUID(0x1122334455667788L ^ rowId, 0x0102030405060708L + rowId);
    }

    private static final class ExpectedRow {
        final String table;
        final long rowId;
        final String sym;
        final Long longValue;
        final Double doubleValue;
        final String textValue;
        final UUID uuidValue;
        final int t0MaxStageAtWrite;
        final boolean isMustEncodeAsUuid;

        private ExpectedRow(
                String table,
                long rowId,
                String sym,
                Long longValue,
                Double doubleValue,
                String textValue,
                UUID uuidValue,
                int t0MaxStageAtWrite,
                boolean isMustEncodeAsUuid
        ) {
            this.table = table;
            this.rowId = rowId;
            this.sym = sym;
            this.longValue = longValue;
            this.doubleValue = doubleValue;
            this.textValue = textValue;
            this.uuidValue = uuidValue;
            this.t0MaxStageAtWrite = t0MaxStageAtWrite;
            this.isMustEncodeAsUuid = isMustEncodeAsUuid;
        }

        static ExpectedRow t0Numeric(String table, long rowId, String sym, long value, int maxStage) {
            return new ExpectedRow(table, rowId, sym, value, (double) value, Long.toString(value), null, maxStage, false);
        }

        static ExpectedRow t0Floating(String table, long rowId, String sym, double value, int maxStage) {
            return new ExpectedRow(table, rowId, sym, null, value, Double.toString(value), null, maxStage, false);
        }

        static ExpectedRow text(String table, long rowId, String sym, String value) {
            return new ExpectedRow(table, rowId, sym, null, null, value, null, -1, false);
        }

        static ExpectedRow uuid(String table, long rowId, String sym, UUID value, boolean isMustEncodeAsUuid) {
            return new ExpectedRow(table, rowId, sym, null, null, value.toString(), value, -1, isMustEncodeAsUuid);
        }

        void assertDecodedMatches(String runDesc, String mode, DecodedRow actual) {
            Assert.assertEquals(runDesc + " row_id=" + rowId + " table mismatch", table, actual.table);
            Assert.assertEquals(runDesc + " row_id=" + rowId + " sym mismatch", sym, actual.sym);
            if ("strict".equals(mode)) {
                if (isMustEncodeAsUuid) {
                    Assert.assertEquals(runDesc + " row_id=" + rowId + " strict UUID fell back to non-UUID",
                            QwpConstants.TYPE_UUID, actual.vWireType);
                } else if (t0MaxStageAtWrite == 0) {
                    // t0 was still at INT when written; strict must narrow longColumn -> TYPE_INT.
                    Assert.assertEquals(runDesc + " row_id=" + rowId + " strict INT fell back to non-INT",
                            QwpConstants.TYPE_INT, actual.vWireType);
                } else if (t0MaxStageAtWrite == 1) {
                    Assert.assertTrue(runDesc + " row_id=" + rowId + " unexpected strict t0 wire type: " + actual.vWireType,
                            actual.vWireType == QwpConstants.TYPE_INT || actual.vWireType == QwpConstants.TYPE_LONG);
                } else if (t0MaxStageAtWrite == 2) {
                    Assert.assertTrue(runDesc + " row_id=" + rowId + " unexpected strict t0 wire type: " + actual.vWireType,
                            actual.vWireType == QwpConstants.TYPE_INT
                                    || actual.vWireType == QwpConstants.TYPE_LONG
                                    || actual.vWireType == QwpConstants.TYPE_DOUBLE);
                }
            }
            switch (actual.vWireType) {
                case QwpConstants.TYPE_INT:
                case QwpConstants.TYPE_LONG:
                    Assert.assertNotNull(runDesc + " row_id=" + rowId + " unexpected integer wire value", longValue);
                    Assert.assertEquals(runDesc + " row_id=" + rowId, longValue.longValue(), actual.vLong);
                    break;
                case QwpConstants.TYPE_DOUBLE:
                    Assert.assertNotNull(runDesc + " row_id=" + rowId + " unexpected double wire value", doubleValue);
                    Assert.assertEquals(runDesc + " row_id=" + rowId, doubleValue.doubleValue(), actual.vDouble, 0.0);
                    break;
                case QwpConstants.TYPE_UUID:
                    Assert.assertNotNull(runDesc + " row_id=" + rowId + " unexpected UUID wire value", uuidValue);
                    Assert.assertEquals(runDesc + " row_id=" + rowId + " uuid lo",
                            uuidValue.getLeastSignificantBits(), actual.vUuidLo);
                    Assert.assertEquals(runDesc + " row_id=" + rowId + " uuid hi",
                            uuidValue.getMostSignificantBits(), actual.vUuidHi);
                    break;
                case QwpConstants.TYPE_VARCHAR:
                    Assert.assertEquals(runDesc + " row_id=" + rowId + " text mismatch", textValue, actual.vText);
                    break;
                default:
                    Assert.fail(runDesc + " row_id=" + rowId + " unexpected wire type: " + actual.vWireType);
            }
        }
    }

    private static final class DecodedRow {
        final String table;
        final long rowId;
        final String sym;
        final byte vWireType;
        final long vLong;
        final double vDouble;
        final String vText;
        final long vUuidLo;
        final long vUuidHi;

        DecodedRow(
                String table,
                long rowId,
                String sym,
                byte vWireType,
                long vLong,
                double vDouble,
                String vText,
                long vUuidLo,
                long vUuidHi
        ) {
            this.table = table;
            this.rowId = rowId;
            this.sym = sym;
            this.vWireType = vWireType;
            this.vLong = vLong;
            this.vDouble = vDouble;
            this.vText = vText;
            this.vUuidLo = vUuidLo;
            this.vUuidHi = vUuidHi;
        }
    }

    private static final class ConnectionState {
        long ackSequence;
        final Map<String, Long> deliveredVersion = new HashMap<>();
        final List<byte[]> heldAcks = new ArrayList<>();
    }

    private static final class RecordedFrame {
        final TestWebSocketServer.ClientHandler client;
        final byte[] bytes;
        boolean isCommitted;

        RecordedFrame(TestWebSocketServer.ClientHandler client, byte[] bytes, boolean isCommitted) {
            this.client = client;
            this.bytes = bytes;
            this.isCommitted = isCommitted;
        }
    }

    private static final class FuzzSchemaHandler implements TestWebSocketServer.WebSocketServerHandler {
        private final Map<TestWebSocketServer.ClientHandler, ConnectionState> connections = new HashMap<>();
        // Every data frame in arrival order per connection (for strict delta-dict verification).
        private final List<RecordedFrame> receivedFrames = new ArrayList<>();
        private final Map<TestWebSocketServer.ClientHandler, List<RecordedFrame>> pendingDeferredRecorded = new HashMap<>();
        private final boolean isRollbackSupported;
        private final AtomicInteger unexpectedRollbackFrames = new AtomicInteger();
        private int t0Stage;
        private int t1Stage;
        private boolean isT1Missing;
        private long t0Version = 1;
        private long t1Version = 1;
        private boolean isFeedbackEnabled;
        private boolean isHoldingAcks;
        private boolean isInvalidateAllPending;
        private int unavailableDescribeRemaining;

        FuzzSchemaHandler(boolean isT1Missing, boolean isFeedbackEnabled, boolean isRollbackSupported) {
            this.isT1Missing = isT1Missing;
            this.isFeedbackEnabled = isFeedbackEnabled;
            this.isRollbackSupported = isRollbackSupported;
        }

        synchronized int getStage(String table) {
            return "t0".equals(table) ? t0Stage : t1Stage;
        }

        synchronized boolean isMissing(String table) {
            return "t1".equals(table) && isT1Missing;
        }

        synchronized void evolveSchema(String table, boolean isFeedbackEnabled) {
            this.isFeedbackEnabled = isFeedbackEnabled;
            if ("t0".equals(table)) {
                if (t0Stage + 1 < T0_STAGES.length) {
                    t0Stage++;
                    t0Version++;
                }
            } else {
                if (isT1Missing) {
                    isT1Missing = false;
                    t1Version++;
                } else if (t1Stage + 1 < T1_STAGES.length) {
                    t1Stage++;
                    t1Version++;
                }
            }
        }

        synchronized void scheduleInvalidateAll() {
            this.isInvalidateAllPending = true;
        }

        synchronized void setUnavailableDescribeRemaining(int count) {
            this.unavailableDescribeRemaining = count;
        }

        synchronized void setHoldAcks(boolean isHold) {
            this.isHoldingAcks = isHold;
            if (!isHold) {
                for (ConnectionState state : connections.values()) {
                    state.heldAcks.clear();
                }
            }
        }

        synchronized void releaseAcks() {
            this.isHoldingAcks = false;
            Iterator<Map.Entry<TestWebSocketServer.ClientHandler, ConnectionState>> it =
                    connections.entrySet().iterator();
            while (it.hasNext()) {
                Map.Entry<TestWebSocketServer.ClientHandler, ConnectionState> entry = it.next();
                TestWebSocketServer.ClientHandler client = entry.getKey();
                ConnectionState state = entry.getValue();
                boolean isBroken = false;
                for (int i = 0, n = state.heldAcks.size(); i < n; i++) {
                    if (!trySend(client, state.heldAcks.get(i))) {
                        isBroken = true;
                        break;
                    }
                }
                state.heldAcks.clear();
                if (isBroken) {
                    it.remove();
                    pendingDeferredRecorded.remove(client);
                }
            }
        }

        @Override
        public synchronized void onOpen(TestWebSocketServer.ClientHandler client) {
            connections.put(client, new ConnectionState());
            pendingDeferredRecorded.put(client, new ArrayList<>());
        }

        @Override
        public synchronized void onBinaryMessage(TestWebSocketServer.ClientHandler client, byte[] data) {
            ConnectionState state = connections.get(client);
            if (state == null) {
                state = new ConnectionState();
                connections.put(client, state);
                pendingDeferredRecorded.put(client, new ArrayList<>());
            }
            if (data.length >= QwpConstants.HEADER_SIZE
                    && data[QwpConstants.HEADER_OFFSET_FLAGS] == QwpSchemaProtocol.FLAG_CONTROL) {
                ByteBuffer req = ByteBuffer.wrap(data).order(ByteOrder.LITTLE_ENDIAN);
                long requestId = req.getLong(QwpConstants.HEADER_SIZE + 1);
                int nameLen = req.getShort(QwpConstants.HEADER_SIZE + 1 + Long.BYTES) & 0xffff;
                byte[] nameBytes = new byte[nameLen];
                req.position(QwpConstants.HEADER_SIZE + 1 + Long.BYTES + Short.BYTES);
                req.get(nameBytes);
                String tableName = new String(nameBytes, StandardCharsets.UTF_8);

                if (unavailableDescribeRemaining > 0) {
                    unavailableDescribeRemaining--;
                    trySend(client, schemaControlFrame(unavailablePayload(requestId)));
                    return;
                }
                byte[] payload = schemaPayloadFor(tableName, requestId);
                state.deliveredVersion.put(tableName, currentVersionFor(tableName));
                trySend(client, schemaControlFrame(payload));
                return;
            }

            // Handle the bare 12-byte rollback control frame: discard uncommitted deferred
            // frames on this connection and ACK (must never arrive unless server confirmed rollback).
            if (data.length == QwpConstants.HEADER_SIZE
                    && data[QwpConstants.HEADER_OFFSET_FLAGS] == QwpConstants.ROLLBACK_FRAME_FLAGS) {
                if (!isRollbackSupported) {
                    unexpectedRollbackFrames.incrementAndGet();
                }
                List<RecordedFrame> deferredList = pendingDeferredRecorded.get(client);
                if (deferredList != null) {
                    deferredList.clear();
                }
                byte[] ack = buildAckFor(state);
                if (isHoldingAcks) {
                    state.heldAcks.add(ack);
                } else if (!trySend(client, ack)) {
                    connections.remove(client);
                    pendingDeferredRecorded.remove(client);
                }
                return;
            }

            // Model real server FLAG_DEFER_COMMIT semantics: hold ACK and leave frames
            // uncommitted until a non-deferred commit frame arrives on this connection.
            boolean isDeferred = data.length >= QwpConstants.HEADER_SIZE
                    && (data[QwpConstants.HEADER_OFFSET_FLAGS] & QwpConstants.FLAG_DEFER_COMMIT) != 0;
            if (isDeferred) {
                state.ackSequence++;
                RecordedFrame rf = new RecordedFrame(client, data, false);
                receivedFrames.add(rf);
                List<RecordedFrame> deferredList = pendingDeferredRecorded.get(client);
                if (deferredList != null) {
                    deferredList.add(rf);
                }
                return;
            }

            // Non-deferred frame commits this frame plus any pending deferred frames on this connection.
            List<RecordedFrame> deferredList = pendingDeferredRecorded.get(client);
            if (deferredList != null) {
                for (int i = 0, n = deferredList.size(); i < n; i++) {
                    deferredList.get(i).isCommitted = true;
                }
                deferredList.clear();
            }
            receivedFrames.add(new RecordedFrame(client, data, true));

            byte[] ack = buildAckFor(state);
            if (isHoldingAcks) {
                state.heldAcks.add(ack);
            } else if (!trySend(client, ack)) {
                connections.remove(client);
                pendingDeferredRecorded.remove(client);
            }
        }

        private byte[] buildAckFor(ConnectionState state) {
            long seq = state.ackSequence++;
            if (isInvalidateAllPending) {
                isInvalidateAllPending = false;
                state.deliveredVersion.clear();
                return ackInvalidateAll(seq);
            }
            if (isFeedbackEnabled) {
                String staleTable = findStaleTable(state);
                if (staleTable != null) {
                    state.deliveredVersion.put(staleTable, currentVersionFor(staleTable));
                    return ackWithSchemaUpdate(seq, staleTable, schemaPayloadFor(staleTable, 0));
                }
            }
            return QwpWireTestUtils.buildAck(seq);
        }

        private String findStaleTable(ConnectionState state) {
            for (int i = 0; i < TABLES.length; i++) {
                String table = TABLES[i];
                Long delivered = state.deliveredVersion.get(table);
                long current = currentVersionFor(table);
                if (delivered != null && delivered != current) {
                    return table;
                }
            }
            return null;
        }

        private long currentVersionFor(String table) {
            return "t0".equals(table) ? t0Version : (isT1Missing ? -1L : t1Version);
        }

        private byte[] schemaPayloadFor(String table, long requestId) {
            if ("t1".equals(table) && isT1Missing) {
                return ByteBuffer.allocate(1 + 8 + 1).order(ByteOrder.LITTLE_ENDIAN)
                        .put(QwpSchemaProtocol.KIND_SCHEMA)
                        .putLong(requestId)
                        .put((byte) QwpSchemaProtocol.RESULT_MISSING)
                        .array();
            }
            int tableId = "t0".equals(table) ? 10 : 20;
            long version = "t0".equals(table) ? t0Version : t1Version;
            int vType = "t0".equals(table) ? T0_STAGES[t0Stage] : T1_STAGES[t1Stage];
            byte[] rowIdCol = "row_id".getBytes(StandardCharsets.UTF_8);
            byte[] symCol = "sym".getBytes(StandardCharsets.UTF_8);
            byte[] vCol = "v".getBytes(StandardCharsets.UTF_8);
            byte[] tsCol = "ts".getBytes(StandardCharsets.UTF_8);
            int payloadLen = 1 + 8 + 1 + 4 + 8 + 2 + 2
                    + (2 + rowIdCol.length + 4 + 2)
                    + (2 + symCol.length + 4 + 2)
                    + (2 + vCol.length + 4 + 2)
                    + (2 + tsCol.length + 4 + 2);
            ByteBuffer out = ByteBuffer.allocate(payloadLen).order(ByteOrder.LITTLE_ENDIAN);
            out.put(QwpSchemaProtocol.KIND_SCHEMA).putLong(requestId)
                    .put((byte) QwpSchemaProtocol.RESULT_KNOWN)
                    .putInt(tableId).putLong(version).putShort((short) 3).putShort((short) 4)
                    .putShort((short) rowIdCol.length).put(rowIdCol).putInt(ColumnType.LONG).putShort((short) 0)
                    .putShort((short) symCol.length).put(symCol).putInt(ColumnType.SYMBOL).putShort((short) 0)
                    .putShort((short) vCol.length).put(vCol).putInt(vType).putShort((short) 0)
                    .putShort((short) tsCol.length).put(tsCol).putInt(ColumnType.TIMESTAMP_NANO).putShort((short) 0);
            return out.array();
        }

        private static byte[] unavailablePayload(long requestId) {
            return ByteBuffer.allocate(1 + 8 + 1).order(ByteOrder.LITTLE_ENDIAN)
                    .put(QwpSchemaProtocol.KIND_SCHEMA)
                    .putLong(requestId)
                    .put((byte) QwpSchemaProtocol.RESULT_UNAVAILABLE)
                    .array();
        }

        private static byte[] schemaControlFrame(byte[] payload) {
            ByteBuffer out = ByteBuffer.allocate(QwpConstants.HEADER_SIZE + payload.length)
                    .order(ByteOrder.LITTLE_ENDIAN);
            out.putInt(QwpConstants.MAGIC_MESSAGE).put((byte) QwpConstants.VERSION)
                    .put(QwpSchemaProtocol.FLAG_CONTROL).putShort((short) 0).putInt(payload.length)
                    .put(payload);
            return out.array();
        }

        private static byte[] ackInvalidateAll(long sequence) {
            return ByteBuffer.allocate(1 + 8 + 2).order(ByteOrder.LITTLE_ENDIAN)
                    .put((byte) (WebSocketResponse.STATUS_OK | WebSocketResponse.SCHEMA_FEEDBACK_MODE_INVALIDATE_ALL))
                    .putLong(sequence).putShort((short) 0)
                    .array();
        }

        private static byte[] ackWithSchemaUpdate(long sequence, String tableName, byte[] schemaPayload) {
            byte[] name = tableName.getBytes(StandardCharsets.UTF_8);
            ByteBuffer ack = ByteBuffer.allocate(1 + 8 + 2 + 2 + 2 + name.length + 4 + schemaPayload.length)
                    .order(ByteOrder.LITTLE_ENDIAN);
            ack.put((byte) (WebSocketResponse.STATUS_OK | WebSocketResponse.SCHEMA_FEEDBACK_MODE_UPDATES))
                    .putLong(sequence).putShort((short) 0)
                    .putShort((short) 1).putShort((short) name.length).put(name)
                    .putInt(schemaPayload.length).put(schemaPayload);
            return ack.array();
        }

        private static boolean trySend(TestWebSocketServer.ClientHandler client, byte[] frame) {
            try {
                client.sendBinary(frame);
                return true;
            } catch (IOException ignored) {
                return false;
            }
        }

        synchronized void verifyAllCommittedFrames(
                String runDesc,
                String mode,
                Map<Long, ExpectedRow> committedRows,
                Set<Long> mustNotAppear
        ) {
            Assert.assertEquals(
                    runDesc + " rollback frame sent to server without rollback support",
                    0,
                    unexpectedRollbackFrames.get()
            );
            Map<TestWebSocketServer.ClientHandler, List<String>> dictsByConn = new HashMap<>();
            Set<Long> seenCommittedRowIds = new HashSet<>();

            for (int i = 0, n = receivedFrames.size(); i < n; i++) {
                RecordedFrame rf = receivedFrames.get(i);
                List<String> dict = dictsByConn.get(rf.client);
                if (dict == null) {
                    dict = new ArrayList<>();
                    dictsByConn.put(rf.client, dict);
                }
                // Decode every frame (even uncommitted deferred ones) so delta-dict continuity
                // and wire framing are checked across all frames on every connection.
                List<DecodedRow> rows = decodeDataFrame(rf.bytes, dict);
                if (!rf.isCommitted) {
                    continue;
                }
                for (int r = 0, rn = rows.size(); r < rn; r++) {
                    DecodedRow actual = rows.get(r);
                    Assert.assertFalse(
                            runDesc + " discarded/rejected row_id appeared on wire: " + actual.rowId,
                            mustNotAppear.contains(actual.rowId)
                    );
                    ExpectedRow expected = committedRows.get(actual.rowId);
                    Assert.assertNotNull(
                            runDesc + " unknown row_id appeared on wire: " + actual.rowId,
                            expected
                    );
                    expected.assertDecodedMatches(runDesc, mode, actual);
                    seenCommittedRowIds.add(actual.rowId);
                }
            }

            for (Long expectedId : committedRows.keySet()) {
                if (!seenCommittedRowIds.contains(expectedId)) {
                    Assert.fail(runDesc + " committed row_id lost: " + expectedId
                            + " seen=" + seenCommittedRowIds
                            + " committed=" + committedRows.keySet()
                            + " frames=" + receivedFrames.size());
                }
            }
        }

        private static List<DecodedRow> decodeDataFrame(byte[] frame, List<String> dict) {
            QwpWireTestUtils.accumulateDeltaDictionary(frame, dict, false);

            ByteBuffer in = ByteBuffer.wrap(frame).order(ByteOrder.LITTLE_ENDIAN);
            Assert.assertEquals(QwpConstants.MAGIC_MESSAGE, in.getInt());
            Assert.assertEquals(QwpConstants.VERSION, in.get() & 0xff);
            int flags = in.get() & 0xff;
            int tableCount = in.getShort() & 0xffff;
            int payloadLen = in.getInt();
            Assert.assertEquals(in.remaining(), payloadLen);

            if ((flags & QwpConstants.FLAG_DELTA_SYMBOL_DICT) != 0) {
                readVarint(in);
                int deltaCount = readVarint(in);
                for (int i = 0; i < deltaCount; i++) {
                    readString(in);
                }
            }
            if (tableCount == 0) {
                Assert.assertFalse("trailing bytes in delta/commit-only frame", in.hasRemaining());
                return Collections.emptyList();
            }

            List<DecodedRow> result = new ArrayList<>();
            for (int t = 0; t < tableCount; t++) {
                String tableName = readString(in);
                int rowCount = readVarint(in);
                int colCount = readVarint(in);
                String[] colNames = new String[colCount];
                byte[] colTypes = new byte[colCount];
                for (int c = 0; c < colCount; c++) {
                    colNames[c] = readString(in);
                    colTypes[c] = in.get();
                }

                long[] rowIds = new long[rowCount];
                String[] syms = new String[rowCount];
                byte vType = -1;
                long[] vLongs = new long[rowCount];
                double[] vDoubles = new double[rowCount];
                String[] vTexts = new String[rowCount];
                long[] vUuidLo = new long[rowCount];
                long[] vUuidHi = new long[rowCount];

                for (int c = 0; c < colCount; c++) {
                    String colName = colNames[c];
                    byte wireType = colTypes[c];
                    boolean hasNullBitmap = (in.get() & 0xff) != 0;
                    boolean[] isNull = new boolean[rowCount];
                    int valueCount = rowCount;
                    if (hasNullBitmap) {
                        int bitmapLen = (rowCount + 7) / 8;
                        byte[] bitmap = new byte[bitmapLen];
                        in.get(bitmap);
                        valueCount = 0;
                        for (int r = 0; r < rowCount; r++) {
                            if ((bitmap[r >>> 3] & (1 << (r & 7))) != 0) {
                                isNull[r] = true;
                            } else {
                                valueCount++;
                            }
                        }
                    }

                    if ("row_id".equals(colName)) {
                        Assert.assertEquals(QwpConstants.TYPE_LONG, wireType);
                        for (int r = 0; r < rowCount; r++) {
                            Assert.assertFalse("row_id must not be null", isNull[r]);
                            rowIds[r] = in.getLong();
                        }
                    } else if ("sym".equals(colName)) {
                        Assert.assertEquals(QwpConstants.TYPE_SYMBOL, wireType);
                        for (int r = 0; r < rowCount; r++) {
                            if (!isNull[r]) {
                                int globalId = readVarint(in);
                                Assert.assertTrue("symbol id out of bounds: " + globalId + " >= " + dict.size(),
                                        globalId >= 0 && globalId < dict.size());
                                syms[r] = dict.get(globalId);
                            }
                        }
                    } else if ("v".equals(colName)) {
                        vType = wireType;
                        readVColumn(in, wireType, rowCount, valueCount, isNull,
                                vLongs, vDoubles, vTexts, vUuidLo, vUuidHi);
                    } else {
                        Assert.fail("unexpected column in fuzz frame: " + colName);
                    }
                }

                for (int r = 0; r < rowCount; r++) {
                    result.add(new DecodedRow(
                            tableName, rowIds[r], syms[r], vType,
                            vLongs[r], vDoubles[r], vTexts[r], vUuidLo[r], vUuidHi[r]
                    ));
                }
            }
            Assert.assertFalse("trailing bytes in data frame", in.hasRemaining());
            return result;
        }

        private static void readVColumn(
                ByteBuffer in,
                byte wireType,
                int rowCount,
                int valueCount,
                boolean[] isNull,
                long[] vLongs,
                double[] vDoubles,
                String[] vTexts,
                long[] vUuidLo,
                long[] vUuidHi
        ) {
            switch (wireType) {
                case QwpConstants.TYPE_INT:
                    for (int r = 0; r < rowCount; r++) {
                        if (!isNull[r]) {
                            vLongs[r] = in.getInt();
                        }
                    }
                    break;
                case QwpConstants.TYPE_LONG:
                    for (int r = 0; r < rowCount; r++) {
                        if (!isNull[r]) {
                            vLongs[r] = in.getLong();
                        }
                    }
                    break;
                case QwpConstants.TYPE_DOUBLE:
                    for (int r = 0; r < rowCount; r++) {
                        if (!isNull[r]) {
                            vDoubles[r] = in.getDouble();
                        }
                    }
                    break;
                case QwpConstants.TYPE_UUID:
                    for (int r = 0; r < rowCount; r++) {
                        if (!isNull[r]) {
                            vUuidLo[r] = in.getLong();
                            vUuidHi[r] = in.getLong();
                        }
                    }
                    break;
                case QwpConstants.TYPE_VARCHAR:
                    int[] offsets = new int[valueCount + 1];
                    for (int i = 0; i <= valueCount; i++) {
                        offsets[i] = in.getInt();
                    }
                    byte[] data = new byte[offsets[valueCount]];
                    in.get(data);
                    int idx = 0;
                    for (int r = 0; r < rowCount; r++) {
                        if (!isNull[r]) {
                            int start = offsets[idx];
                            int end = offsets[idx + 1];
                            vTexts[r] = new String(data, start, end - start, StandardCharsets.UTF_8);
                            idx++;
                        }
                    }
                    break;
                default:
                    Assert.fail("unexpected v wire type: " + wireType);
            }
        }

        private static int readVarint(ByteBuffer in) {
            int result = 0;
            int shift = 0;
            int b;
            do {
                b = in.get() & 0xff;
                result |= (b & 0x7f) << shift;
                shift += 7;
            } while ((b & 0x80) != 0);
            return result;
        }

        private static String readString(ByteBuffer in) {
            int len = readVarint(in);
            byte[] bytes = new byte[len];
            in.get(bytes);
            return new String(bytes, StandardCharsets.UTF_8);
        }
    }
}
