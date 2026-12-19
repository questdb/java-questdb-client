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

package io.questdb.client.cutlass.qwp.client;

/**
 * The sender explicitly requires strict transactional mode ({@code transaction=strict},
 * {@link io.questdb.client.Sender.LineSenderBuilder#strictTransactional(boolean)}, or
 * {@link QwpWebSocketSender#setStrictTransactional(boolean)}) but the server completed
 * the WebSocket upgrade without advertising {@code X-QWP-Max-Uncommitted-Rows}.
 * <p>
 * Servers that omit {@code X-QWP-Max-Uncommitted-Rows} also predate
 * {@code FLAG_STRICT}: they silently ignore the flag and commit a table's
 * deferred rows on their own once their {@code qwp.max.uncommitted.rows} is
 * reached, which would split the transaction and leave rolled-back rows
 * committed. The sender refuses such a server rather than substitute a weaker
 * guarantee; upgrade the server or use {@code transaction=on}.
 */
public final class QwpStrictTransactionMismatchException extends QwpCapabilityMismatchException {

    public QwpStrictTransactionMismatchException(String host, int port) {
        super(host, port, "WebSocket upgrade failed: server does not support strict transactions [host=");
        put(host).put(", port=").put(port)
                .put(", missing=X-QWP-Max-Uncommitted-Rows]; upgrade the server or use transaction=on");
    }

    @Override
    public String getCapabilityName() {
        return "strict-transaction";
    }

    @Override
    public String getErrorPrefix() {
        return "strict-transaction-mismatch";
    }
}
