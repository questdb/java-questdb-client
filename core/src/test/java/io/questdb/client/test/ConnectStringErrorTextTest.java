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

package io.questdb.client.test;

import io.questdb.client.QuestDB;
import io.questdb.client.Sender;
import io.questdb.client.cutlass.line.LineSenderException;
import io.questdb.client.cutlass.qwp.client.QwpQueryClient;
import io.questdb.client.impl.ConfigSchema;
import io.questdb.client.std.Rnd;
import io.questdb.client.test.cutlass.auth.MockOidcServer;
import io.questdb.client.test.cutlass.qwp.websocket.TestWebSocketServer;
import io.questdb.client.test.tools.TestUtils;
import org.junit.Assert;
import org.junit.Assume;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;

import java.io.File;
import java.io.PrintWriter;
import java.io.StringWriter;
import java.security.Provider;
import java.security.Security;
import java.util.Base64;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import static io.questdb.client.test.tools.TestUtils.assertMemoryLeak;

/**
 * What an error may repeat of a connect string: a text that can be what its place takes, never
 * one that can be a secret in the wrong place.
 */
public class ConnectStringErrorTextTest {
    // Has nonspacing and spacing combining marks.
    private static final String DEVANAGARI_HOST = "\u0939\u093f\u0928\u094d\u0926\u0940.test";
    private static final EntryPoint BUILDER = config -> Sender.builder(config);
    private static final EntryPoint CONNECT = config -> QuestDB.connect(config).close();
    private static final EntryPoint QUERY = config -> QwpQueryClient.fromConfig(config).close();
    // Most of them resolve only where a hosts file has them, or are a placeholder that nobody filled in.
    private static final String[] ODD_HOSTS = {
            "${DB2}", "<db2>", "{db2}", "db 2", "db\u00a02", "db+1", "zoe\u2019s-mac.local", "user@db", "db/path", "db=1",
            "db username=u", DEVANAGARI_HOST, "bu\u0308cher.test", "db\ud83d\ude00.test", "\ud835\udd38.test",
            repeat("a", 64) + ".test",
    };
    private static final EntryPoint SENDER = config -> Sender.fromConfig(config).close();
    private static final EntryPoint[] ENTRY_POINTS = {SENDER, BUILDER, CONNECT, QUERY};
    private static final EntryPoint[] SENDER_ENTRY_POINTS = {SENDER, BUILDER};
    private static final EntryPoint[] WS_SENDER_ENTRY_POINTS = {SENDER, BUILDER, CONNECT};
    private static final String[] LEGACY_SCHEMES = {"http", "https", "tcp", "tcps", "udp"};
    private static final String SCHEMES = "supported-schemas=[http, https, tcp, tcps, ws, wss, udp]]";
    private static final String[] WS_SCHEMES = {"ws", "wss"};

    @Rule
    public final TemporaryFolder folder = new TemporaryFolder();
    private final Rnd rnd = TestUtils.generateRandom(null);

    @Test
    public void testAddressListConnectsToItsGoodEntry() throws Exception {
        assertMemoryLeak(() -> {
            for (String host : ODD_HOSTS) {
                AtomicInteger requests = new AtomicInteger();
                try (MockOidcServer server = new MockOidcServer((method, path, body) -> {
                    requests.incrementAndGet();
                    return MockOidcServer.raw("HTTP/1.1 204 No Content\r\nContent-Length: 0\r\n\r\n");
                })) {
                    try (Sender sender = Sender.fromConfig("http::addr=127.0.0.1:" + server.port() + "," + host
                            + ":9000;protocol_version=2;")) {
                        sender.table("t").longColumn("v", 1).atNow();
                        sender.flush();
                    }
                    Assert.assertEquals(host, 1, requests.get());
                }
                try (TestWebSocketServer server = new TestWebSocketServer(new TestWebSocketServer.WebSocketServerHandler() {
                })) {
                    server.start();
                    String config = "ws::addr=127.0.0.1:" + server.getPort() + "," + host + ":9000;";
                    for (String mode : new String[]{"off", "async"}) {
                        try (Sender ignored = Sender.fromConfig(config + "initial_connect_retry=" + mode + ";")) {
                            Assert.assertNotNull(host, server.pollAuthorizationHeader(30, TimeUnit.SECONDS));
                        }
                    }
                }
            }
        });
    }

    @Test
    public void testAddressShowsNamesOfEveryScript() throws Exception {
        assertMemoryLeak(() -> {
            // the port is wrong, so that the error has to show the host or to hide it
            String[] shown = {
                    // the three kinds of combining marks: nonspacing, spacing, enclosing
                    "bu\u0308cher.test", DEVANAGARI_HOST, "a\u20dd.test",
                    // letters and digits that take two chars each, as many as a part of a host can have
                    repeat("\ud835\udd38", 63) + ".\ud835\udfd8",
            };
            String[] hidden = {
                    "db\ud83d\ude00.test", "db\ud835.test", "db\udd38.test", "db+1", "zoe\u2019s-mac.local",
                    repeat("\ud835\udd38", 64), repeat("u\u0308", 32),
            };
            for (String host : shown) {
                assertAddressText(host + ":x", host + ":x");
            }
            for (String host : hidden) {
                assertAddressText(host + ":x", "entry 1 " + notShown(host + ":x"));
            }
        });
    }

    @Test
    public void testAddressWithSlashNamesTheExpectedForm() throws Exception {
        assertMemoryLeak(() -> {
            for (String entry : new String[]{"localhost:9000/", "/localhost:x", "http://localhost", "localhost/db=1:9000/exec"}) {
                assertAddressText(entry, "entry 1 " + notShownAddress(entry));
            }
            // the first colon ends the host for these transports
            String url = "http://localhost:9000";
            for (String scheme : LEGACY_SCHEMES) {
                assertError(BUILDER, scheme + "::addr=" + url + ";", null,
                        "cannot parse a port from the address, use IPv4 address or a domain name [address=entry 1 "
                                + "<not shown, 21 characters; addr takes host or host:port, without scheme or path>]");
            }
        });
    }

    @Test
    public void testBlankInsteadOfSemicolonInFreeText() throws Exception {
        assertMemoryLeak(() -> {
            String secret = secret();
            String dir = folder.getRoot().getAbsolutePath() + "/missing/sf";
            for (String option : new String[]{"token", "password", "pass", "tls_roots_password", "tls_key", "TOKEN"}) {
                for (String gap : new String[]{" ", "\u00a0", ";;", ",", "&", " , ", " tls_cert=/c.pem "}) {
                    for (String equals : new String[]{"=", " = "}) {
                        String next = gap + option + equals + secret;
                        String refused = ": it holds the option " + option.toLowerCase() + "; options are separated by one ';'";
                        String roots = "::addr=127.0.0.1:1;tls_roots=/r.pem" + next + ";";
                        for (String scheme : new String[]{"https", "tcps"}) {
                            for (EntryPoint entryPoint : SENDER_ENTRY_POINTS) {
                                assertError(entryPoint, scheme + roots, secret, "invalid tls_roots" + refused);
                            }
                        }
                        for (EntryPoint entryPoint : ENTRY_POINTS) {
                            assertError(entryPoint, "wss" + roots, secret, "invalid tls_roots" + refused);
                        }
                        String value = next.replace(";;", ";");
                        for (String scheme : WS_SCHEMES) {
                            for (EntryPoint entryPoint : WS_SENDER_ENTRY_POINTS) {
                                assertError(entryPoint, scheme + "::addr=127.0.0.1:1;owned_by=team" + next + ";", secret,
                                        "invalid owned_by" + refused);
                            }
                            for (String durability : new String[]{"memory", "periodic"}) {
                                assertErrorStartsWith(SENDER, scheme + "::addr=127.0.0.1:1;sf_durability=" + durability
                                                + ";sf_dir=" + dir + next + ";", secret,
                                        "could not create sf_dir: " + swallowed(dir + value) + " rc=");
                            }
                        }
                        String user = ";username=admin" + next + ";";
                        String shownUser = "username=" + swallowed("admin" + value) + "]";
                        assertError(config -> Sender.builder(config).httpToken("t"),
                                "http::addr=h1" + user + "password=p;", secret,
                                "authentication username was already configured [" + shownUser);
                        assertError(config -> Sender.builder(config).httpTokenProvider(() -> "t"),
                                "ws::addr=h1" + user + "password=p;", secret,
                                "authentication username was already configured [" + shownUser);
                        assertError(config -> Sender.builder(config).httpUsernamePassword("u", "p"),
                                "https::addr=h1" + user + "password=p;", secret,
                                "authentication username was already configured [" + shownUser);
                        assertError(config -> Sender.builder(config).enableAuth("u"),
                                "tcp::addr=h1" + user + "token=" + ecKey() + ";", secret,
                                "authentication keyId was already configured [keyId="
                                        + swallowed("admin" + value) + "]");
                    }
                }
            }
        });
    }

    @Test
    public void testBlankInsteadOfSemicolonInKeywordsAndNumbers() throws Exception {
        String[][] legacy = {
                // schemes, option, value, text after the value
                {"https,tcps", "tls_verify", "on", ", allowed-values=[on, unsafe_off]]"},
                {"http,https,tcp,tcps,udp", "auto_flush", "on", ", allowed-values=[on, off]]"},
                {"http,https,tcp,tcps,udp", "auto_flush_interval", "100", "]"},
                {"http,https,tcp,tcps,udp", "auto_flush_rows", "100", "]"},
                {"http,https,tcp,tcps,udp", "connect_timeout", "100", "]"},
                {"http,https,tcp,tcps,udp", "init_buf_size", "64k", "]"},
                {"http,https,tcp,tcps,udp", "max_buf_size", "1m", "]"},
                {"http,https,tcp,tcps,udp", "max_name_len", "64", "]"},
                {"http,https,tcp,tcps,udp", "protocol_version", "2", "]"},
                {"http,https,tcp,tcps,udp", "request_min_throughput", "100", "]"},
                {"http,https,tcp,tcps,udp", "request_timeout", "100", "]"},
                {"http,https,tcp,tcps,udp", "retry_timeout", "100", "]"},
                {"tcp,tcps", "auto_flush_bytes", "100", "]"},
                {"udp", "max_datagram_size", "100", "]"},
                {"udp", "multicast_ttl", "1", "]"},
        };
        String[][] ingress = {
                {"auto_flush", "on", ", allowed-values=[on, off]]"},
                {"auto_flush_bytes", "100", "]"},
                {"auto_flush_interval", "100", "]"},
                {"auto_flush_rows", "100", "]"},
                {"catch_up_cap_gap_min_escalation_window_millis", "100", "]"},
                {"close_flush_timeout_millis", "100", "]"},
                {"connection_listener_inbox_capacity", "100", "]"},
                {"drain_orphans", "on", ", allowed-values=[on, off, true, false]]"},
                {"durable_ack_keepalive_interval_millis", "100", "]"},
                {"error_inbox_capacity", "100", "]"},
                {"initial_connect_retry", "on", ", allowed-values=[on, off, true, false, sync, async]]"},
                {"keepalive_interval_millis", "100", "]"},
                {"max_background_drainers", "1", "]"},
                {"max_frame_rejections", "1", "]"},
                {"max_name_len", "64", "]"},
                {"poison_min_escalation_window_millis", "100", "]"},
                {"reconnect_initial_backoff_millis", "100", "]"},
                {"reconnect_max_backoff_millis", "100", "]"},
                {"reconnect_max_duration_millis", "100", "]"},
                {"request_durable_ack", "on", ", allowed-values=[on, off, local, replicated, local,replicated]]"},
                {"schema_mode", "auto", ", allowed-values=[auto, strict, off]]"},
                {"schema_ttl_millis", "100", "]"},
                {"schema_wait_millis", "100", "]"},
                {"sf_append_deadline_millis", "100", "]"},
                {"sf_durability", "memory", ", allowed-values=[memory, periodic, flush, append]]"},
                {"sf_max_segment_bytes", "64k", "]"},
                {"sf_max_total_bytes", "1g", "]"},
                {"sf_sync_interval_millis", "100", "]"},
                {"symbol_dict_reset", "on", ", allowed-values=[on, off]]"},
                {"symbol_dict_reset_max_wait_millis", "100", "]"},
                {"symbol_dict_reset_threshold", "100", "]"},
                {"transaction", "on", ", allowed-values=[on, off]]"},
        };
        String[][] egress = {
                {"auth_timeout_ms", "100", ""},
                {"buffer_pool_size", "1", ""},
                {"compression", "raw", " (expected zstd, raw, auto)"},
                {"compression_level", "1", ""},
                {"connect_timeout", "100", ""},
                {"failover", "on", " (expected on, off)"},
                {"failover_backoff_initial_ms", "1", ""},
                {"failover_backoff_max_ms", "1", ""},
                {"failover_max_attempts", "1", ""},
                {"failover_max_duration_ms", "1", ""},
                {"initial_credit", "1", ""},
                {"max_batch_rows", "1", ""},
                {"query_timeout_ms", "1", ""},
                {"target", "any", " (expected any, primary, replica)"},
        };
        String[][] pool = {
                {"acquire_timeout_ms", "1", ""},
                {"housekeeper_interval_ms", "100", ""},
                {"idle_timeout_ms", "1", ""},
                {"lazy_connect", "true", " (expected true, false, on, off)"},
                {"max_lifetime_ms", "1", ""},
                {"query_close_timeout_ms", "1", ""},
                {"query_pool_max", "1", ""},
                {"query_pool_min", "1", ""},
                {"sender_pool_max", "1", ""},
                {"sender_pool_min", "1", ""},
        };
        assertMemoryLeak(() -> {
            String secret = secret();
            for (String[] row : legacy) {
                String value = row[2] + " password=" + secret;
                for (String scheme : row[0].split(",")) {
                    for (EntryPoint entryPoint : SENDER_ENTRY_POINTS) {
                        assertError(entryPoint, scheme + "::addr=127.0.0.1:1;" + row[1] + '=' + value + ";", secret,
                                "invalid " + row[1] + " [value=" + swallowed(value) + row[3]);
                    }
                }
            }
            for (String scheme : WS_SCHEMES) {
                for (String[] row : ingress) {
                    String value = row[1] + " password=" + secret;
                    for (EntryPoint entryPoint : WS_SENDER_ENTRY_POINTS) {
                        assertError(entryPoint, scheme + "::addr=127.0.0.1:1;" + row[0] + '=' + value + ";", secret,
                                "invalid " + row[0] + " [value=" + swallowed(value) + row[2]);
                    }
                }
                for (String[] row : egress) {
                    String value = row[1] + " password=" + secret;
                    for (EntryPoint entryPoint : new EntryPoint[]{CONNECT, QUERY}) {
                        assertError(entryPoint, scheme + "::addr=127.0.0.1:1;" + row[0] + '=' + value + ";", secret,
                                "invalid " + row[0] + ": " + swallowed(value) + row[2]);
                    }
                }
                for (String[] row : pool) {
                    String value = row[1] + " password=" + secret;
                    assertError(CONNECT, scheme + "::addr=127.0.0.1:1;" + row[0] + '=' + value + ";", secret,
                            "invalid " + row[0] + ": " + swallowed(value) + row[2]);
                }
            }
            String value = "on password=" + secret;
            // short enough for a value, so only the blank or the '=' tells
            for (String shortValue : new String[]{"on token=Ab1", "on Ab1", "token=Ab1"}) {
                String shown = "<not shown, " + shortValue.length() + " characters; options are separated by ';'>";
                assertError(BUILDER, "http::addr=h1;auto_flush=" + shortValue + ";", "Ab1",
                        "invalid auto_flush [value=" + shown + ", allowed-values=[on, off]]");
                assertError(QUERY, "ws::addr=h1;failover=" + shortValue + ";", "Ab1",
                        "invalid failover: " + shown + " (expected on, off)");
            }
            for (EntryPoint entryPoint : ENTRY_POINTS) {
                assertError(entryPoint, "wss::addr=127.0.0.1:1;tls_verify=" + value + ";", secret,
                        "invalid tls_verify: " + swallowed(value) + " (expected on, unsafe_off)");
            }
        });
    }

    @Test
    public void testBlankInsteadOfSemicolonInUnsyncableDir() throws Exception {
        assertMemoryLeak(() -> {
            String secret = secret();
            File parent = folder.newFolder();
            // without the read permission a directory can be created in it, but not synced
            Assume.assumeTrue(parent.setReadable(false) && parent.list() == null);
            try {
                String dir = parent.getAbsolutePath() + "/sf token=" + secret;
                assertError(SENDER, "ws::addr=127.0.0.1:1;sf_durability=periodic;sf_dir=" + dir + ";", secret,
                        "could not sync parent directory for sf_dir: " + swallowed(dir));
            } finally {
                Assert.assertTrue(parent.setReadable(true));
            }
        });
    }

    @Test
    public void testControlCharacterAfterSecret() throws Exception {
        assertMemoryLeak(() -> {
            String secret = secret();
            String[][] options = {
                    {"addr", "address"}, {"pass", "pass"}, {"password", "password"}, {"tls_roots", "tls_roots"},
                    {"tls_roots_password", "tls_roots_password"}, {"token", "token"}, {"username", "username"},
                    {"client_id", "client_id"}, {"on_parse_error", "on_parse_error"},
            };
            for (char c : new char[]{0, '\t', '\n', '\r', '\u007f', '\u0085'}) {
                for (String[] option : options) {
                    String rest = "::" + option[0] + '=' + secret + c + ";addr=127.0.0.1:1;";
                    for (String scheme : LEGACY_SCHEMES) {
                        String config = scheme + rest;
                        for (EntryPoint entryPoint : SENDER_ENTRY_POINTS) {
                            assertError(entryPoint, config, secret, "invalid " + option[1] + " [error=invalid character '"
                                    + String.format("\\u%04x", (int) c) + "' at position " + config.indexOf(c) + "]");
                        }
                    }
                    for (String scheme : WS_SCHEMES) {
                        String config = scheme + rest;
                        for (EntryPoint entryPoint : ENTRY_POINTS) {
                            assertError(entryPoint, config, secret, "invalid configuration string: invalid character '"
                                    + String.format("\\u%04x", (int) c) + "' at position " + config.indexOf(c));
                        }
                    }
                }
            }
        });
    }

    @Test
    public void testEverydayMistakesKeepTheirText() throws Exception {
        String longestName = "catch_up_cap_gap_min_escalation_window_millix";
        String[][] legacy = {
                {"addr=localhost:abc;", "cannot parse a port from the address, use IPv4 address or a domain name [address=localhost:abc]"},
                {"addr=localhost:9000x;", "cannot parse a port from the address, use IPv4 address or a domain name [address=localhost:9000x]"},
                {"addr=my_host-1.example.com:;", "invalid address, use IPv4 address or a domain name [address=my_host-1.example.com:]"},
                {"addr=[fe80::1%eth0]:9000;", "cannot parse a port from the address, use IPv4 address or a domain name [address=[fe80::1%eth0]:9000]"},
                {"addr=:9000;", "empty host in addr entry [address=:9000]"},
                {"addr=b\u00fccher.example:1,b\u00fccher.example:1;", "duplicated addresses are not allowed [address=b\u00fccher.example:1]"},
                {"addr=localhost:70000;", "invalid port [port=70000]"},
                {"addr=localhost;tokn=x;", "unknown configuration key [key=tokn]"},
                {"addr=localhost;tokenProvider=x;", "unknown configuration key [key=tokenProvider]"},
                {"addr=localhost;" + longestName + "=1;", "unknown configuration key [key=" + longestName + "]"},
                {"addr=localhost;reconnect_max_duration_milliseconds_2=1;", "unknown configuration key [key=reconnect_max_duration_milliseconds_2]"},
                {"addr=localhost;max_name_len=many;", "invalid max_name_len [value=many]"},
                {"addr=localhost;max_name_len=-9_223_372_036_854_775_808;", "invalid max_name_len [value=-9_223_372_036_854_775_808]"},
        };
        String[][] ws = {
                {"addr=localhost:abc;", "invalid port in addr: localhost:abc"},
                {"addr=localhost:70000;", "port out of range in addr: localhost:70000 (must be 1-65535)"},
                {"addr=[::1:9000;", "missing closing ']' in IPv6 addr entry: [::1:9000"},
                {"addr=[1:2:3:4:5:6:7:8]x9000;", "expected ':' after ']' in IPv6 addr entry: [1:2:3:4:5:6:7:8]x9000"},
                {"addr=[1:2:3:4:5:6:7:8]:x;", "invalid port in addr: [1:2:3:4:5:6:7:8]:x"},
                {"addr=[2001:0db8:85a3:0000:0000:8a2e:0370:7334]:x;", "invalid port in addr: [2001:0db8:85a3:0000:0000:8a2e:0370:7334]:x"},
                {"addr=:9000;", "empty host in addr entry: :9000"},
                {"addr=my_host,my_host;", "duplicate addr entry: my_host"},
                {"addr=localhost;tokn=x;", "unknown configuration key: tokn"},
                {"addr=localhost;tokenProvider=x;", "unknown configuration key: tokenProvider"},
                {"addr=localhost;" + longestName + "=1;", "unknown configuration key: " + longestName},
        };
        assertMemoryLeak(() -> {
            for (String[] row : legacy) {
                for (String scheme : LEGACY_SCHEMES) {
                    for (EntryPoint entryPoint : SENDER_ENTRY_POINTS) {
                        assertError(entryPoint, scheme + "::" + row[0], null, row[1]);
                    }
                }
            }
            for (String[] row : ws) {
                for (String scheme : WS_SCHEMES) {
                    for (EntryPoint entryPoint : ENTRY_POINTS) {
                        assertError(entryPoint, scheme + "::" + row[0], null, row[1]);
                    }
                }
            }
            for (String scheme : new String[]{"postgresql", "HTTPS", "java_questdb"}) {
                for (EntryPoint entryPoint : SENDER_ENTRY_POINTS) {
                    assertError(entryPoint, scheme + "::addr=localhost;", null, "invalid schema [schema=" + scheme + ", " + SCHEMES);
                }
                assertError(QUERY, scheme + "::addr=localhost;", null,
                        "unsupported schema [schema=" + scheme + ", supported-schemas=[ws, wss]]");
                assertError(CONNECT, scheme + "::addr=localhost;", null,
                        "cluster configuration must use the ws or wss schema; got: " + scheme);
            }
        });
    }

    @Test
    public void testFreeTextWithoutASecretOptionStaysAsItIs() throws Exception {
        assertMemoryLeak(() -> {
            for (String name : new String[]{"team a", "a=b", "date token", "x-token=1", "my token/a=b", " mytoken=1", "token=1", "=x", "= a=b", "a,b=c", "a&b=c", "a,mytoken=1", "a|token=1"}) {
                assertError(config -> Sender.builder(config).httpToken("t"),
                        "http::addr=h1;username=" + name + ";password=p;", null,
                        "authentication username was already configured [username=" + name + "]");
                String path = folder.getRoot().getAbsolutePath() + "/no dir/" + name;
                assertErrorStartsWith(SENDER, "ws::addr=127.0.0.1:1;sf_dir=" + path + ";", null,
                        "could not create sf_dir: " + path + " rc=");
                Assert.assertEquals(path, Sender.builder("wss::addr=h1;tls_roots=" + path + ";")
                        .wsConfigSnapshotForTest().get("tls_roots"));
            }
        });
    }

    @Test
    public void testHostsAreAcceptedWhateverTheyLookLike() throws Exception {
        assertMemoryLeak(() -> {
            String[] plain = {"my_host", "db-1.example.com", "b\u00fccher.example", "10.0.0.1", repeat("a", 63) + ".b." + repeat("c", 63)};
            for (String[] hosts : new String[][]{plain, ODD_HOSTS, {base64Key(), hex(), secret()}}) {
                for (String host : hosts) {
                    for (String addr : new String[]{host, " " + host + " : 9000 ", "h1:9000," + host, host + ":9000,h1;addr=h2"}) {
                        for (String scheme : LEGACY_SCHEMES) {
                            Assert.assertNotNull(Sender.builder(scheme + "::addr=" + addr + ";"));
                        }
                        for (String scheme : WS_SCHEMES) {
                            String config = scheme + "::addr=" + addr + ";";
                            Assert.assertNotNull(Sender.builder(config + "initial_connect_retry=async;"));
                            QUERY.open(config);
                            // without a pool that connects at start
                            CONNECT.open(config + "sender_pool_min=0;query_pool_min=0;");
                        }
                    }
                }
            }
            // nothing in front of the option, so it can only be the host
            for (String scheme : new String[]{"http", "ws"}) {
                Assert.assertNotNull(Sender.builder(scheme + "::addr=token=t;"));
            }
            for (String host : new String[]{"::1", "fe80::1%eth0", "[1:2:3:4:5:6:7:8]:9000", "2001:0db8:85a3:0000:0000:8a2e:0370:7334",
                    "::ffff:10.0.0.1", "http://localhost:9000", "[${DB2}]:9000", hexWithColons()}) {
                Assert.assertNotNull(Sender.builder("ws::addr=" + host + ";"));
                QUERY.open("ws::addr=" + host + ";");
            }
        });
    }

    @Test
    public void testNoOptionThatSwallowsAnotherShowsIt() throws Exception {
        assertMemoryLeak(() -> {
            String secret = secret();
            String dir = folder.getRoot().getAbsolutePath() + "/missing/";
            for (ConfigSchema.KeySpec spec : ConfigSchema.all()) {
                for (String value : new String[]{"", "on", "1", "x", dir}) {
                    if (spec.name().equals("sf_dir") && !value.equals(dir)) {
                        // a relative path is accepted and creates a folder in the working directory
                        continue;
                    }
                    for (String scheme : WS_SCHEMES) {
                        // without a pool that connects at start
                        String config = scheme + "::addr=127.0.0.1:1;sender_pool_min=0;query_pool_min=0;"
                                + spec.name() + '=' + value + " token=" + secret + ";";
                        for (EntryPoint entryPoint : new EntryPoint[]{BUILDER, CONNECT, QUERY}) {
                            assertHidden(entryPoint, config, secret);
                        }
                    }
                    for (String scheme : LEGACY_SCHEMES) {
                        assertHidden(BUILDER, scheme + "::addr=127.0.0.1:1;" + spec.name() + '=' + value + " token=" + secret + ";", secret);
                    }
                }
            }
        });
    }

    @Test
    public void testPrivateKeyThatTheJvmCannotUse() throws Exception {
        String secret = ecKey();
        // a runtime image without the EC module has no such provider either
        Provider[] all = Security.getProviders();
        Provider[] ec = Security.getProviders("KeyPairGenerator.EC");
        for (Provider provider : ec) {
            Security.removeProvider(provider.getName());
        }
        try {
            for (String scheme : new String[]{"tcp", "tcps"}) {
                String config = scheme + "::addr=h1;username=u;token=" + secret + ";";
                Exception e = failure(BUILDER, config, secret);
                Assert.assertEquals("could not import token", e.getMessage());
                Assert.assertEquals("Failed to decode the private key", e.getCause().getMessage());
            }
        } finally {
            for (int i = 0; i < all.length; i++) {
                // does nothing for a provider that is still there
                Security.insertProviderAt(all[i], i + 1);
            }
        }
    }

    @Test
    public void testSecretInPlaceOfAddress() throws Exception {
        assertMemoryLeak(() -> {
            String userInfo = secret();
            String[] secrets = {
                    // base64 with its own characters, base64url of a longer key, hex
                    base64Key(), Base64.getUrlEncoder().withoutPadding().encodeToString(randomBytes(64)), hex(),
                    // one character longer than a part of a host can be
                    repeat("a", 64),
            };
            for (String secret : secrets) {
                String entry = secret + ":1";
                String shown = notShownAddress(entry);
                for (String scheme : LEGACY_SCHEMES) {
                    for (EntryPoint entryPoint : SENDER_ENTRY_POINTS) {
                        String text = "duplicated addresses are not allowed [address=entry ";
                        assertError(entryPoint, scheme + "::addr=" + entry + "," + entry + ";", secret, text + "2 " + shown + "]");
                        assertError(entryPoint, scheme + "::addr=h1," + entry + ";addr=" + entry + ";", secret, text + "3 " + shown + "]");
                    }
                }
                for (String scheme : WS_SCHEMES) {
                    for (EntryPoint entryPoint : ENTRY_POINTS) {
                        String text = "duplicate addr entry: entry ";
                        assertError(entryPoint, scheme + "::addr=" + entry + "," + entry + ";", secret, text + "2 " + shown);
                        assertError(entryPoint, scheme + "::addr=h1," + entry + ";addr=" + entry + ";", secret, text + "3 " + shown);
                    }
                }
            }
            // one colon more than an address can have; the other transports take it for an IPv6 address
            String hexWithColons = hexWithColons();
            for (String scheme : LEGACY_SCHEMES) {
                for (EntryPoint entryPoint : SENDER_ENTRY_POINTS) {
                    assertError(entryPoint, scheme + "::addr=" + hexWithColons + ";", hexWithColons,
                            "cannot parse a port from the address, use IPv4 address or a domain name [address=entry 1 " + notShown(hexWithColons) + "]");
                }
            }
            // a user name and password in front of the host, a secret for a port, a URL
            for (String entry : new String[]{"admin:" + userInfo + "@h1", "h1:" + userInfo, "https://h1/" + userInfo}) {
                for (String scheme : LEGACY_SCHEMES) {
                    for (EntryPoint entryPoint : SENDER_ENTRY_POINTS) {
                        assertError(entryPoint, scheme + "::addr=" + entry + ";", userInfo,
                                "cannot parse a port from the address, use IPv4 address or a domain name [address=entry 1 " + notShownAddress(entry) + "]");
                    }
                }
                for (String scheme : WS_SCHEMES) {
                    for (EntryPoint entryPoint : ENTRY_POINTS) {
                        assertError(entryPoint, scheme + "::addr=" + entry + ";", userInfo,
                                "invalid port in addr: entry 1 " + notShownAddress(entry));
                    }
                }
            }
        });
    }

    @Test
    public void testSecretInPlaceOfAddressPart() throws Exception {
        assertMemoryLeak(() -> {
            String secret = base64Key();
            String[][] legacy = {
                    {secret + ":", "invalid address, use IPv4 address or a domain name"},
                    {secret + ":x", "cannot parse a port from the address, use IPv4 address or a domain name"},
            };
            String[][] ws = {
                    {secret + ":x", "invalid port in addr: ", ""},
                    {secret + ":0", "port out of range in addr: ", " (must be 1-65535)"},
                    {"[" + secret, "missing closing ']' in IPv6 addr entry: ", ""},
                    {"[::1]" + secret, "expected ':' after ']' in IPv6 addr entry: ", ""},
                    {"[::1]:" + secret, "invalid port in addr: ", ""},
            };
            for (String[] row : legacy) {
                for (String scheme : LEGACY_SCHEMES) {
                    for (EntryPoint entryPoint : SENDER_ENTRY_POINTS) {
                        assertError(entryPoint, scheme + "::addr=" + row[0] + ";", secret,
                                row[1] + " [address=entry 1 " + notShownAddress(row[0]) + "]");
                    }
                }
            }
            for (String[] row : ws) {
                for (String scheme : WS_SCHEMES) {
                    for (EntryPoint entryPoint : ENTRY_POINTS) {
                        assertError(entryPoint, scheme + "::addr=" + row[0] + ";", secret,
                                row[1] + "entry 1 " + notShownAddress(row[0]) + row[2]);
                    }
                }
            }
        });
    }

    @Test
    public void testSecretInPlaceOfOptionName() throws Exception {
        assertMemoryLeak(() -> {
            // the last ones are one character longer than what is shown
            for (String secret : new String[]{secret(), hex(), 'A' + repeat("b", 30), repeat("b", 46)}) {
                for (String scheme : LEGACY_SCHEMES) {
                    for (EntryPoint entryPoint : SENDER_ENTRY_POINTS) {
                        assertError(entryPoint, scheme + "::addr=127.0.0.1:1;" + secret + "=x;", secret,
                                "unknown configuration key [key=" + notShown(secret) + "]");
                    }
                }
                for (String scheme : WS_SCHEMES) {
                    for (EntryPoint entryPoint : ENTRY_POINTS) {
                        assertError(entryPoint, scheme + "::addr=127.0.0.1:1;" + secret + "=x;", secret,
                                "unknown configuration key: " + notShown(secret));
                    }
                }
            }
        });
    }

    @Test
    public void testSecretInPlaceOfScheme() throws Exception {
        assertMemoryLeak(() -> {
            for (String secret : new String[]{secret(), hex()}) {
                for (String config : new String[]{secret, secret + "::addr=127.0.0.1:1;"}) {
                    for (EntryPoint entryPoint : SENDER_ENTRY_POINTS) {
                        assertError(entryPoint, config, secret, "invalid schema [schema=" + notShown(secret) + ", " + SCHEMES);
                    }
                    assertError(QUERY, config, secret,
                            "unsupported schema [schema=" + notShown(secret) + ", supported-schemas=[ws, wss]]");
                    assertError(CONNECT, config, secret,
                            "cluster configuration must use the ws or wss schema; got: " + notShown(secret));
                }
            }
        });
    }

    @Test
    public void testSecretInPlaceOfValue() throws Exception {
        assertMemoryLeak(() -> {
            // the last one is one character longer than what is shown
            for (String secret : new String[]{secret(), hex(), repeat("9", 31)}) {
                for (String scheme : LEGACY_SCHEMES) {
                    assertError(BUILDER, scheme + "::addr=127.0.0.1:1;max_name_len=" + secret + ";", secret,
                            "invalid max_name_len [value=" + notShown(secret) + "]");
                }
                for (String scheme : WS_SCHEMES) {
                    assertError(QUERY, scheme + "::addr=127.0.0.1:1;target=" + secret + ";", secret,
                            "invalid target: " + notShown(secret) + " (expected any, primary, replica)");
                }
            }
        });
    }

    @Test
    public void testSwallowedSecretOptionInAddrIsRefused() throws Exception {
        assertMemoryLeak(() -> {
            String secret = secret();
            for (String option : new String[]{"token", "password", "pass", "tls_roots_password", "tls_key", "PASSWORD"}) {
                String expected = "invalid addr: it holds the option " + option.toLowerCase() + "; options are separated by one ';'";
                for (String gap : new String[]{" ", "  ", "\u00a0", "\u2003", ",", " , ", "&", ";;", " username=u "}) {
                    for (String before : new String[]{"h1", "h1:9000", "h1:9000,h2", "[::1]:9000", "${DB2}"}) {
                        String rest = "::addr=" + before + gap + option + '=' + secret + ";";
                        for (String scheme : LEGACY_SCHEMES) {
                            for (EntryPoint entryPoint : SENDER_ENTRY_POINTS) {
                                assertError(entryPoint, scheme + rest, secret, expected);
                            }
                        }
                        for (String scheme : WS_SCHEMES) {
                            for (EntryPoint entryPoint : ENTRY_POINTS) {
                                assertError(entryPoint, scheme + rest, secret, expected);
                            }
                        }
                    }
                }
            }
        });
    }

    // The entry has a port that is not a number.
    private static void assertAddressText(String entry, String expected) throws Exception {
        for (String scheme : LEGACY_SCHEMES) {
            for (EntryPoint entryPoint : SENDER_ENTRY_POINTS) {
                assertError(entryPoint, scheme + "::addr=" + entry + ";", null,
                        "cannot parse a port from the address, use IPv4 address or a domain name [address=" + expected + "]");
            }
        }
        for (String scheme : WS_SCHEMES) {
            for (EntryPoint entryPoint : ENTRY_POINTS) {
                assertError(entryPoint, scheme + "::addr=" + entry + ";", null, "invalid port in addr: " + expected);
            }
        }
    }

    private static void assertError(EntryPoint entryPoint, String config, String secret, String expected) throws Exception {
        Assert.assertEquals(expected, failure(entryPoint, config, secret).getMessage());
    }

    private static void assertErrorStartsWith(EntryPoint entryPoint, String config, String secret, String expected) throws Exception {
        String message = failure(entryPoint, config, secret).getMessage();
        Assert.assertTrue(message, message.startsWith(expected));
    }

    private static void assertHidden(EntryPoint entryPoint, String config, String secret) {
        try {
            entryPoint.open(config);
        } catch (Exception e) {
            assertHidden(e, config, secret);
        }
    }

    private static void assertHidden(Exception e, String config, String secret) {
        StringWriter trace = new StringWriter();
        e.printStackTrace(new PrintWriter(trace, true));
        Assert.assertFalse(config.replace(secret, "<secret>") + " shows the secret: "
                + trace.toString().replace(secret, "<secret>"), trace.toString().contains(secret));
    }

    private static Exception failure(EntryPoint entryPoint, String config, String secret) throws Exception {
        try {
            entryPoint.open(config);
        } catch (Exception e) {
            if (secret != null) {
                assertHidden(e, config, secret);
            }
            // what the methods of the Sender declare
            Assert.assertTrue(e.getClass().getName(), e instanceof LineSenderException || entryPoint == CONNECT || entryPoint == QUERY);
            return e;
        }
        throw new AssertionError("accepted: " + (secret == null ? config : config.replace(secret, "<secret>")));
    }

    private static String notShown(String text) {
        return "<not shown, " + text.length() + " characters" + (text.indexOf('=') < 0 ? ">" : "; options are separated by ';'>");
    }

    private static String notShownAddress(String entry) {
        String text = notShown(entry);
        return entry.indexOf('/') < 0 ? text
                : text.substring(0, text.length() - 1) + "; addr takes host or host:port, without scheme or path>";
    }

    private static String repeat(String text, int count) {
        StringBuilder sb = new StringBuilder();
        for (int i = 0; i < count; i++) {
            sb.append(text);
        }
        return sb.toString();
    }

    private static String swallowed(String text) {
        return "<not shown, " + text.length() + " characters; options are separated by ';'>";
    }

    private String base64Key() {
        // the slash and the padding are always there
        return "/" + Base64.getEncoder().encodeToString(randomBytes(31));
    }

    private String ecKey() {
        return Base64.getUrlEncoder().withoutPadding().encodeToString(randomBytes(31));
    }

    private String hex() {
        StringBuilder sb = new StringBuilder("a");
        for (byte b : randomBytes(32)) {
            sb.append(String.format("%02x", b & 0xff));
        }
        return sb.toString();
    }

    private String hexWithColons() {
        StringBuilder sb = new StringBuilder("aa");
        for (byte b : randomBytes(9)) {
            sb.append(String.format(":%02x", b & 0xff));
        }
        return sb.toString();
    }

    private byte[] randomBytes(int count) {
        byte[] bytes = new byte[count];
        for (int i = 0; i < count; i++) {
            bytes[i] = (byte) rnd.nextInt();
        }
        return bytes;
    }

    // As long as a 256-bit key in base64url, with letters and digits only, so that it also fits a name.
    private String secret() {
        String alphabet = "ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789";
        StringBuilder sb = new StringBuilder("S");
        while (sb.length() < 43) {
            sb.append(alphabet.charAt(rnd.nextInt(alphabet.length())));
        }
        return sb.toString();
    }

    private interface EntryPoint {
        void open(String config) throws Exception;
    }
}
