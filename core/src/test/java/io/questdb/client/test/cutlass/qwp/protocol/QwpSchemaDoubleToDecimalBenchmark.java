/*+*****************************************************************************
 *     ___                  _   ____  ____
 *    / _ \ _   _  ___  ___| |_|  _ \| __ )
 *   | | | | | | |/ _ \/ __| __| | | |  _ \
 *   | |_| | |_| |  __/\__ \ |_| |_| | |_) |
 *    \__\_\\__,_|\___||___/\__|____/|____/
 *
 * Copyright (c) 2014-2019 Appsicle
 * Copyright (c) 2019-2026 QuestDB
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 * http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 ******************************************************************************/

package io.questdb.client.test.cutlass.qwp.protocol;

import io.questdb.client.cairo.ColumnType;
import io.questdb.client.cutlass.qwp.protocol.QwpConstants;
import io.questdb.client.cutlass.qwp.protocol.QwpSchemaBinding;
import io.questdb.client.cutlass.qwp.protocol.QwpTableBuffer;
import org.openjdk.jmh.annotations.Benchmark;
import org.openjdk.jmh.annotations.BenchmarkMode;
import org.openjdk.jmh.annotations.Fork;
import org.openjdk.jmh.annotations.Level;
import org.openjdk.jmh.annotations.Measurement;
import org.openjdk.jmh.annotations.Mode;
import org.openjdk.jmh.annotations.OutputTimeUnit;
import org.openjdk.jmh.annotations.Param;
import org.openjdk.jmh.annotations.Scope;
import org.openjdk.jmh.annotations.Setup;
import org.openjdk.jmh.annotations.State;
import org.openjdk.jmh.annotations.TearDown;
import org.openjdk.jmh.annotations.Warmup;
import org.openjdk.jmh.runner.Runner;
import org.openjdk.jmh.runner.RunnerException;
import org.openjdk.jmh.runner.options.Options;
import org.openjdk.jmh.runner.options.OptionsBuilder;

import java.util.concurrent.TimeUnit;

/**
 * Per-row cost of writing a DOUBLE value into a DECIMAL column through
 * {@link QwpSchemaBinding#doubleColumn} versus writing a raw DOUBLE without
 * schema binding. Run with {@link #main}.
 */
@State(Scope.Thread)
@BenchmarkMode(Mode.AverageTime)
@OutputTimeUnit(TimeUnit.NANOSECONDS)
@Warmup(iterations = 3, time = 1)
@Measurement(iterations = 5, time = 1)
@Fork(1)
public class QwpSchemaDoubleToDecimalBenchmark {
    private static final String COLUMN = "price";
    private static final int ROWS_PER_BATCH = 1_000;
    private QwpSchemaBinding binding128;
    private QwpSchemaBinding binding256;
    private QwpSchemaBinding binding64;
    private QwpTableBuffer buffer128;
    private QwpTableBuffer buffer256;
    private QwpTableBuffer buffer64;
    private QwpTableBuffer legacyBuffer;
    private double parsedValue;
    @Param({"12345678.123456", "123.456", "12345678901.123456"})
    private String value;

    public static void main(String[] args) throws RunnerException {
        Options opt = new OptionsBuilder()
                .include(QwpSchemaDoubleToDecimalBenchmark.class.getSimpleName())
                .build();
        new Runner(opt).run();
    }

    @Benchmark
    public void legacyDouble() {
        legacyBuffer.getOrCreateColumn(COLUMN, QwpConstants.TYPE_DOUBLE, true).addDouble(parsedValue);
        legacyBuffer.nextRow();
        if (legacyBuffer.getRowCount() == ROWS_PER_BATCH) {
            legacyBuffer.reset();
        }
    }

    @Benchmark
    public void schemaDecimal128() {
        binding128.doubleColumn(COLUMN, parsedValue);
        buffer128.nextRow();
        if (buffer128.getRowCount() == ROWS_PER_BATCH) {
            buffer128.reset();
        }
    }

    @Benchmark
    public void schemaDecimal256() {
        binding256.doubleColumn(COLUMN, parsedValue);
        buffer256.nextRow();
        if (buffer256.getRowCount() == ROWS_PER_BATCH) {
            buffer256.reset();
        }
    }

    @Benchmark
    public void schemaDecimal64() {
        binding64.doubleColumn(COLUMN, parsedValue);
        buffer64.nextRow();
        if (buffer64.getRowCount() == ROWS_PER_BATCH) {
            buffer64.reset();
        }
    }

    @Setup(Level.Trial)
    public void setUp() {
        parsedValue = Double.parseDouble(value);
        legacyBuffer = new QwpTableBuffer("t");
        buffer64 = new QwpTableBuffer("t");
        binding64 = QwpSchemaTestFixtures.binding(buffer64,
                QwpSchemaTestFixtures.column(COLUMN, ColumnType.getDecimalType(18, 6)));
        buffer128 = new QwpTableBuffer("t");
        binding128 = QwpSchemaTestFixtures.binding(buffer128,
                QwpSchemaTestFixtures.column(COLUMN, ColumnType.getDecimalType(38, 10)));
        buffer256 = new QwpTableBuffer("t");
        binding256 = QwpSchemaTestFixtures.binding(buffer256,
                QwpSchemaTestFixtures.column(COLUMN, ColumnType.getDecimalType(76, 20)));
    }

    @TearDown(Level.Trial)
    public void tearDown() {
        legacyBuffer.close();
        buffer64.close();
        buffer128.close();
        buffer256.close();
    }
}
