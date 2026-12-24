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

package io.questdb.client.test.cutlass.http.client;


import io.questdb.client.cutlass.http.client.AbstractResponse;
import io.questdb.client.cutlass.http.client.Fragment;
import io.questdb.client.cutlass.http.client.HttpClientException;
import io.questdb.client.std.MemoryTag;
import io.questdb.client.std.Os;
import io.questdb.client.std.Unsafe;
import io.questdb.client.std.str.StringSink;
import io.questdb.client.test.tools.TestUtils;
import org.junit.Assert;
import org.junit.Test;

public class ResponseTest {

    @Test(timeout = 30_000)
    public void testNoArgRecvHonoursPositiveDefaultTimeout() {
        // The ILP flush path reads via the no-arg recv(), which delegates to recv(defaultTimeout). With a
        // positive defaultTimeout (the production HttpClient timeout) the whole-call bound applies on that
        // path too, so a server yielding no application bytes cannot wedge a single recv() past the timeout.
        // The explicit recv(int) path is covered by testRecvHonoursTotalTimeoutWhenNoApplicationBytesArrive.
        final long memSize = 64;
        final long mem = Unsafe.malloc(memSize, MemoryTag.NATIVE_DEFAULT);
        try {
            final AbstractResponse rsp = new AbstractResponse(mem, mem + memSize, 50) { // positive defaultTimeout
                @Override
                protected int recvOrDie(long bufLo, long bufHi, int timeout) {
                    Os.sleep(1); // a readability wakeup that decrypts to no application bytes
                    return 0;
                }
            };
            rsp.begin(mem, mem, 16); // content length 16, nothing received yet
            try {
                rsp.recv(); // no-arg: delegates to recv(defaultTimeout=50)
                Assert.fail("expected the no-arg recv to time out under a positive default timeout");
            } catch (HttpClientException e) {
                Assert.assertTrue(e.isTimeout());
                Assert.assertTrue(e.getMessage(), e.getMessage().contains("timed out"));
            }
        } finally {
            Unsafe.free(mem, memSize, MemoryTag.NATIVE_DEFAULT);
        }
    }

    @Test
    public void testNoSplit() {
        String[] expectedFragments = {
                "abcdefghjklzxnmd0123456789"
        };
        String[] actualFragments = {
                "abcdefghjklzxnmd0123456789"
        };
        assertResponse(expectedFragments, actualFragments);
    }

    @Test(timeout = 30_000)
    public void testRecvHonoursTotalTimeoutWhenNoApplicationBytesArrive() {
        // A Content-Length response whose socket reads yield no application bytes - e.g. an incomplete or
        // empty TLS record over a hostile or MITM'd link, where JavaTlsClientSocket.recv returns 0 on
        // BUFFER_UNDERFLOW without a disconnect - must not keep a single recv() running past its timeout.
        // recv(timeout) bounds the whole call, not each socket read, so the while (len == 0) loop aborts
        // once the timeout elapses. Without the bound this recv() never returns and the @Test timeout
        // fires instead.
        final long memSize = 64;
        final long mem = Unsafe.malloc(memSize, MemoryTag.NATIVE_DEFAULT);
        try {
            final AbstractResponse rsp = new AbstractResponse(mem, mem + memSize, -1) {
                @Override
                protected int recvOrDie(long bufLo, long bufHi, int timeout) {
                    Os.sleep(1); // a readability wakeup that decrypts to no application bytes
                    return 0;
                }
            };
            rsp.begin(mem, mem, 16); // content length 16, nothing received yet
            try {
                rsp.recv(50);
                Assert.fail("expected recv to time out when no application bytes arrive");
            } catch (HttpClientException e) {
                Assert.assertTrue(e.isTimeout());
                Assert.assertTrue(e.getMessage(), e.getMessage().contains("timed out"));
            }
        } finally {
            Unsafe.free(mem, memSize, MemoryTag.NATIVE_DEFAULT);
        }
    }

    @Test
    public void testRecvClampsTrailingBytesAndNotifiesComplete() {
        final long memSize = 64;
        final long mem = Unsafe.malloc(memSize, MemoryTag.NATIVE_DEFAULT);
        try {
            final int[] completed = new int[1];
            final boolean[] trailing = new boolean[1];
            final AbstractResponse rsp = new AbstractResponse(mem, mem + memSize, -1) {
                @Override
                protected void onResponseComplete(boolean hasTrailingBytes) {
                    completed[0]++;
                    trailing[0] = hasTrailingBytes;
                }

                @Override
                protected int recvOrDie(long bufLo, long bufHi, int timeout) {
                    throw new AssertionError("unexpected recv");
                }
            };

            final String payload = "helloEXTRA";
            for (int i = 0; i < payload.length(); i++) {
                Unsafe.getUnsafe().putByte(mem + i, (byte) payload.charAt(i));
            }
            rsp.begin(mem, mem + payload.length(), 5);
            Assert.assertEquals(0, completed[0]);
            Fragment f = rsp.recv(1_000);
            Assert.assertNotNull(f);
            StringSink sink = new StringSink();
            for (long p = f.lo(); p < f.hi(); p++) {
                sink.put((char) Unsafe.getUnsafe().getByte(p));
            }
            TestUtils.assertEquals("hello", sink);
            Assert.assertEquals(1, completed[0]);
            Assert.assertTrue(trailing[0]);
            Assert.assertNull(rsp.recv(1_000));

            // Zero-length response completes immediately on begin(), flagging any trailing bytes.
            completed[0] = 0;
            trailing[0] = false;
            rsp.begin(mem, mem, 0);
            Assert.assertEquals(1, completed[0]);
            Assert.assertFalse(trailing[0]);
            Assert.assertNull(rsp.recv(1_000));

            completed[0] = 0;
            trailing[0] = false;
            rsp.begin(mem, mem + 3, 0);
            Assert.assertEquals(1, completed[0]);
            Assert.assertTrue(trailing[0]);
            Assert.assertNull(rsp.recv(1_000));
        } finally {
            Unsafe.free(mem, memSize, MemoryTag.NATIVE_DEFAULT);
        }
    }

    @Test
    public void testSplit1() {
        String[] expectedFragments = {
                "abcdefghjklzxnmd",
                "0123456789"
        };
        String[] actualFragments = {
                "abcdefghjklzxnmd",
                "0123456789"
        };
        assertResponse(expectedFragments, actualFragments);
    }

    @Test
    public void testSplit2() {
        String[] expectedFragments = {
                "abcdefghjklzxnmd0123456789"
        };
        String[] actualFragments = {
                "",
                "",
                "",
                "",
                "abcdefghjklzxnmd0123456789"
        };
        assertResponse(expectedFragments, actualFragments);
    }

    @Test
    public void testSplit3() {
        String[] expectedFragments = {
                "abcdefg",
                "hjklzxnmd",
                "0123456789"
        };
        String[] actualFragments = {
                "abcdefg",
                "hjklzxnmd",
                "0123456789"
        };
        assertResponse(expectedFragments, actualFragments);
    }

    private static void assertResponse(String[] expectedFragments, String[] actualFragments) {
        long memSize = 4096;
        long mem = Unsafe.malloc(memSize, MemoryTag.NATIVE_DEFAULT);
        try {
            final AbstractResponse rsp = new AbstractResponse(mem, mem + memSize, -1) {
                int fragIndex = 0;
                int fragOffset = 0;

                @Override
                protected int recvOrDie(long bufLo, long bufHi, int timeout) {
                    String frag = actualFragments[fragIndex];
                    int fragLen = frag.length() - fragOffset;
                    int bufRemaining = (int) (bufHi - bufLo);

                    final int n;
                    final int o = fragOffset;
                    if (fragLen <= bufRemaining) {
                        fragIndex++;
                        fragOffset = 0;
                        n = fragLen;
                    } else {
                        fragOffset += bufRemaining;
                        n = bufRemaining;
                    }
                    for (int i = 0; i < n; i++) {
                        Unsafe.getUnsafe().putByte(bufLo + i, (byte) frag.charAt(o + i));
                    }
                    return n;
                }
            };

            StringSink sink = new StringSink();
            for (String expectedFragment : expectedFragments) {
                rsp.begin(mem, mem, expectedFragment.length());
                Fragment fragment = rsp.recv();
                Assert.assertNotNull(fragment);
                sink.clear();
                for (long p = rsp.lo(); p < rsp.hi(); p++) {
                    sink.put((char) Unsafe.getUnsafe().getByte(p));
                }
                TestUtils.assertEquals(expectedFragment, sink);
            }
            Assert.assertNull(rsp.recv());
        } finally {
            Unsafe.free(mem, memSize, MemoryTag.NATIVE_DEFAULT);
        }
    }

    static {
        Os.init();
    }
}