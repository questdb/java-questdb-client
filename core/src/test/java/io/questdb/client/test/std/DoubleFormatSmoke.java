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

import io.questdb.client.std.str.StringSink;

/**
 * Standalone (no JUnit) smoke check that double formatting works against the
 * packaged jar on the running JDK. The extreme-exponent values exercise the
 * Ryu double formatter and its {@code Compat.multiplyHigh()} bridge (pure-Java
 * split-multiply on Java 8 vs {@code Math.multiplyHigh()} on Java 9+). Run by
 * {@link JarPackagingIT} on the build JDK (plus any JDKs in
 * {@code QUESTDB_SMOKE_JDKS}), and by CI against the JDK 8-built jar on JDK
 * 25, 26 and 27-ea under several object-header layouts.
 */
public final class DoubleFormatSmoke {

    public static void main(String[] args) {
        double[] values = {
                0.0d,
                123.456d,
                // formerly FdBig slow-path values
                1.0E-300,
                Double.MIN_VALUE,
                Double.MAX_VALUE,
                -2.225073858507201E-308,
                1.1317400099603851E308
        };
        for (int i = 0; i < values.length; i++) {
            double d = values[i];
            StringSink sink = new StringSink();
            sink.put(d);
            String formatted = sink.toString();
            if (Double.doubleToLongBits(Double.parseDouble(formatted)) != Double.doubleToLongBits(d)) {
                System.err.println("FAIL: " + d + " formatted as \"" + formatted + "\" does not round-trip");
                System.exit(1);
            }
        }
        System.out.println("OK: double formatting works on Java " + System.getProperty("java.version"));
    }

    private DoubleFormatSmoke() {
    }
}
