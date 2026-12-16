/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.apache.flink.table.runtime.functions.table.externalruntime;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIfEnvironmentVariable;

import java.io.BufferedInputStream;
import java.io.BufferedOutputStream;
import java.io.ByteArrayOutputStream;
import java.io.File;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.net.InetSocketAddress;
import java.net.Socket;
import java.nio.ByteBuffer;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * PRE's and POST's stateful engines against two real flinke2c runtimes running the keyed AuctionCountFunction: a
 * checkpoint, then one runtime is killed and restarted mid-stream. Every auction's counts must still be exactly
 * 1..n. Runs only with {@code FLINKE2C_RUNTIME} (runtime binary) and {@code FLINKE2C_UDF_LIB} (directory with the
 * AuctionCountFunction library).
 */
@EnabledIfEnvironmentVariable(named = "FLINKE2C_RUNTIME", matches = ".+")
class ExternalRuntimeStatefulFailoverITCase {

    private static final int KEY_GROUPS = 8;
    private static final int ROWS = 20_000;
    private static final int AUCTIONS = 101;

    private final Map<Long, long[]> results = new ConcurrentHashMap<>();
    private final List<String> errors = new java.util.concurrent.CopyOnWriteArrayList<>();
    private final java.util.concurrent.atomic.AtomicInteger checkpointRestores =
            new java.util.concurrent.atomic.AtomicInteger();
    private final java.util.concurrent.atomic.AtomicInteger initialRestores =
            new java.util.concurrent.atomic.AtomicInteger();
    private volatile boolean running = true;

    @Test
    void testKeyedStateSurvivesRuntimeCrash() throws Exception {
        final int portA = freePort();
        final int portB = freePort();
        Process a = startRuntime(portA);
        Process b = startRuntime(portB);
        final ExternalRuntimeStatefulPost post = new ExternalRuntimeStatefulPost(KEY_GROUPS, 20_000);
        final FakePost[] posts = {new FakePost(0, portA, post), new FakePost(1, portB, post)};
        for (FakePost p : posts) {
            p.start();
        }
        final ExternalRuntimeTcpConfig config =
                ExternalRuntimeTcpConfig.from(
                        "runtimes=127.0.0.1:" + portA + ",127.0.0.1:" + portB
                                + ";parallelism=auto;stateKey=auction;keyGroups=" + KEY_GROUPS
                                + ";failoverReconnectBackoffMs=200;stateTimeoutMs=20000");
        final ExternalRuntimeStatefulPre pre = newPre(config, true);
        try {
            pre.open(0L);
            for (long rowId = 0; rowId < ROWS; rowId++) {
                appendRow(pre, rowId);
                if (rowId % 64 == 0) {
                    pre.tick();
                    Thread.sleep(1);
                }
                if (rowId == 6_000) {
                    pre.snapshot(1L);
                    assertThat(post.takeCheckpoint(1L)).hasSize(KEY_GROUPS);
                    pre.checkpointComplete(1L);
                }
                if (rowId == 9_000) {
                    b.destroyForcibly().waitFor();
                }
                if (rowId == 14_000) {
                    b = startRuntime(portB);
                }
            }
            pre.finish();
        } finally {
            running = false;
            pre.close();
            for (FakePost p : posts) {
                p.close();
            }
            a.destroyForcibly();
            b.destroyForcibly();
        }

        assertExactCounts();
        // every key group started from its initial state; B's moved to A with the checkpoint's state, and after B's
        // restart the rebalance moved key groups back to it (released states)
        assertThat(initialRestores.get()).isEqualTo(KEY_GROUPS);
        assertThat(checkpointRestores.get()).isGreaterThan(KEY_GROUPS / 2);
    }

    /**
     * Planned migration: runtime A runs alone, B joins (A hands it half of the key groups), then A gets SIGTERM
     * (LEAVING: all key groups move to B) and exits by itself. No checkpoint: every restored state is a released one.
     */
    @Test
    void testKeyedStateMovesOnScaleOutAndScaleIn() throws Exception {
        final int portA = freePort();
        final int portB = freePort();
        final Process a = startRuntime(portA);
        Process b = null;
        final ExternalRuntimeStatefulPost post = new ExternalRuntimeStatefulPost(KEY_GROUPS, 20_000);
        final FakePost[] posts = {new FakePost(0, portA, post), new FakePost(1, portB, post)};
        for (FakePost p : posts) {
            p.start();
        }
        final ExternalRuntimeTcpConfig config =
                ExternalRuntimeTcpConfig.from(
                        "runtimes=127.0.0.1:" + portA + ",127.0.0.1:" + portB
                                + ";parallelism=auto;stateKey=auction;keyGroups=" + KEY_GROUPS
                                + ";failoverReconnectBackoffMs=200;stateTimeoutMs=20000");
        final ExternalRuntimeStatefulPre pre = newPre(config, false);
        boolean aExitedByItself;
        try {
            pre.open(0L);
            for (long rowId = 0; rowId < ROWS; rowId++) {
                appendRow(pre, rowId);
                if (rowId % 8 == 0) {
                    pre.tick();
                    Thread.sleep(1);
                }
                if (rowId == 4_000) {
                    b = startRuntime(portB);
                }
                if (rowId == 12_000) {
                    a.destroy(); // SIGTERM
                }
            }
            pre.finish();
            aExitedByItself = a.waitFor(6, TimeUnit.SECONDS);
        } finally {
            running = false;
            pre.close();
            for (FakePost p : posts) {
                p.close();
            }
            a.destroyForcibly();
            if (b != null) {
                b.destroyForcibly();
            }
        }

        assertExactCounts();
        assertThat(initialRestores.get()).as("initial adoptions").isEqualTo(KEY_GROUPS);
        // half moved to B at the scale out, the rest when A left
        assertThat(checkpointRestores.get()).as("released states restored").isEqualTo(KEY_GROUPS);
        assertThat(aExitedByItself).as("A exits once its key groups moved away").isTrue();
        assertThat(java.nio.file.Files.readString(runtimeLog(portA))).contains("all key groups moved away");
    }

    private void assertExactCounts() {
        assertThat(errors).isEmpty();
        assertThat(results).hasSize(ROWS);
        final Map<Long, Long> expected = new HashMap<>();
        for (long rowId = 0; rowId < ROWS; rowId++) {
            final long[] r = results.get(rowId);
            final long auction = (rowId * 7919L) % AUCTIONS;
            assertThat(r[0]).as("auction of row %d", rowId).isEqualTo(auction);
            final long count = expected.merge(auction, 1L, Long::sum);
            assertThat(r[1]).as("count of row %d (auction %d)", rowId, auction).isEqualTo(count);
        }
    }

    private static ExternalRuntimeStatefulPre newPre(ExternalRuntimeTcpConfig config, boolean checkpointing) {
        final String handshake = preConfigJson();
        return new ExternalRuntimeStatefulPre(
                config.selectEndpoints(0, 1),
                config,
                64,
                checkpointing,
                new ExternalRuntimeStatefulPre.Dialer() {
                    @Override
                    public Socket dial(String host, int port) throws IOException {
                        final Socket s = new Socket();
                        s.connect(new InetSocketAddress(host, port), 2000);
                        return s;
                    }

                    @Override
                    public void handshake(BufferedOutputStream out) throws IOException {
                        ExternalRuntimeOperator.writeLengthPrefixedJson(out, handshake);
                    }
                });
    }

    private static void appendRow(ExternalRuntimeStatefulPre pre, long rowId) {
        final long auction = (rowId * 7919L) % AUCTIONS;
        final ByteArrayOutputStream key = new ByteArrayOutputStream();
        ExternalRuntimeStateProtocol.appendKeyBytes(
                key,
                org.apache.flink.table.data.GenericRowData.of(auction),
                0,
                new org.apache.flink.table.types.logical.BigIntType());
        final int kg = ExternalRuntimeStateProtocol.keyGroup(key.toByteArray(), key.size(), KEY_GROUPS);
        final byte[] frame =
                ByteBuffer.allocate(4 + 4 + 8 + 4 + 1 + 8)
                        .putInt(4 + 8 + 4 + 1 + 8)
                        .putInt(0)
                        .putLong(rowId)
                        .putInt(kg)
                        .put((byte) 0)
                        .putLong(auction)
                        .array();
        pre.appendRow(frame, frame.length, rowId, kg);
    }

    private static java.nio.file.Path runtimeLog(int port) {
        return new File(System.getProperty("java.io.tmpdir"), "rt-" + port + ".log").toPath();
    }

    private static String preConfigJson() {
        return "{\"role\":\"pre\",\"functionClass\":\"org.example.flinke2c.AuctionCountFunction\","
                + "\"functionKind\":\"scalar\",\"externalOnly\":true,\"reorderResponses\":false,\"countedResponses\":true,"
                + "\"functionArgs\":[{\"name\":\"auction\",\"type\":\"BIGINT\"}],"
                + "\"functionResults\":[{\"outputName\":\"cnt\",\"outputType\":\"BIGINT\"}],"
                + "\"stateMode\":\"keyed\",\"keyGroups\":" + KEY_GROUPS + ","
                + "\"preFields\":[{\"name\":\"__op\"},{\"name\":\"__rowId\"},{\"name\":\"auction\",\"wireType\":\"BIGINT\"}],"
                + "\"postFields\":[{\"name\":\"__op\"},{\"name\":\"__rowId\"},{\"name\":\"auction\",\"wireType\":\"BIGINT\"},"
                + "{\"name\":\"cnt\",\"wireType\":\"BIGINT\"}]}";
    }

    private Process startRuntime(int port) throws Exception {
        final String lib =
                new File(System.getenv("FLINKE2C_UDF_LIB"), libName()).getAbsolutePath();
        final Process p =
                new ProcessBuilder(
                                System.getenv("FLINKE2C_RUNTIME"),
                                "--in-port", String.valueOf(port),
                                "--listen-host", "127.0.0.1",
                                "--udf-lang", "rust",
                                "--rust-udf-lib", lib,
                                "--workers", "1")
                        .redirectErrorStream(true)
                        .redirectOutput(new File(System.getProperty("java.io.tmpdir"), "rt-" + port + ".log"))
                        .start();
        for (int i = 0; i < 200; i++) {
            try (Socket s = new Socket()) {
                s.connect(new InetSocketAddress("127.0.0.1", port), 100);
                Thread.sleep(50);
                return p;
            } catch (IOException e) {
                Thread.sleep(50);
            }
        }
        throw new IllegalStateException("runtime on port " + port + " did not start");
    }

    private static String libName() {
        final String os = System.getProperty("os.name").toLowerCase();
        return "liborg_example_flinke2c_auction_count_function" + (os.contains("mac") ? ".dylib" : ".so");
    }

    private static int freePort() throws IOException {
        try (java.net.ServerSocket s = new java.net.ServerSocket(0)) {
            return s.getLocalPort();
        }
    }

    /** POST's side of one runtime: reconnects, reads results and control frames, sends cumulative ACKs. */
    private final class FakePost {
        private final int index;
        private final int port;
        private final ExternalRuntimeStatefulPost post;
        private volatile Socket socket;
        private volatile OutputStream out;
        private Thread reader;
        private Thread acker;

        FakePost(int index, int port, ExternalRuntimeStatefulPost post) {
            this.index = index;
            this.port = port;
            this.post = post;
        }

        void start() {
            reader = new Thread(this::readLoop, "fake-post-read-" + index);
            reader.setDaemon(true);
            reader.start();
            acker = new Thread(this::ackLoop, "fake-post-ack-" + index);
            acker.setDaemon(true);
            acker.start();
        }

        void close() throws Exception {
            final Socket s = socket;
            if (s != null) {
                s.close();
            }
            reader.join(2000);
            acker.join(2000);
        }

        private synchronized void write(byte[] frame) throws IOException {
            final OutputStream o = out;
            if (o == null) {
                throw new IOException("not connected");
            }
            o.write(frame);
            o.flush();
        }

        private void readLoop() {
            while (running) {
                try (Socket s = new Socket()) {
                    s.connect(new InetSocketAddress("127.0.0.1", port), 500);
                    s.setTcpNoDelay(true);
                    final OutputStream o = new BufferedOutputStream(s.getOutputStream());
                    ExternalRuntimeOperator.writeLengthPrefixedJson(o, "{\"role\":\"post\"}");
                    o.flush();
                    synchronized (this) {
                        out = o;
                        socket = s;
                    }
                    final InputStream in = new BufferedInputStream(s.getInputStream());
                    while (running) {
                        final byte[] payload = readFrame(in);
                        if (payload[0] < 0) {
                            post.onControlFrame(
                                    index,
                                    payload,
                                    (ep, frame) -> {
                                        // [len][op][kg][marker]...
                                        final long marker = ByteBuffer.wrap(frame).getLong(12);
                                        (marker >= 0 ? checkpointRestores : initialRestores).incrementAndGet();
                                        write(frame);
                                    });
                            continue;
                        }
                        final ByteBuffer p = ByteBuffer.wrap(payload);
                        p.getInt();
                        final long rowId = p.getLong();
                        p.get();
                        final int count = p.getInt();
                        if (count != 1) {
                            errors.add("row " + rowId + ": " + count + " results");
                            continue;
                        }
                        p.getInt();
                        p.getLong();
                        p.get();
                        final long[] r = {p.getLong(), p.getLong()};
                        final long[] old = results.putIfAbsent(rowId, r);
                        if (old != null && (old[0] != r[0] || old[1] != r[1])) {
                            errors.add("row " + rowId + " differs on replay: " + old[1] + " vs " + r[1]);
                        }
                    }
                } catch (IOException e) {
                    synchronized (this) {
                        out = null;
                    }
                    sleep(100);
                }
            }
        }

        private void ackLoop() {
            long acked = -1;
            while (running) {
                long contiguous = acked;
                while (results.containsKey(contiguous + 1)) {
                    contiguous++;
                }
                if (contiguous > acked) {
                    try {
                        write(ByteBuffer.allocate(16).putInt(12).putInt(-1).putLong(contiguous).array());
                        acked = contiguous;
                    } catch (IOException ignored) {
                        // reconnecting
                    }
                }
                sleep(20);
            }
        }
    }

    private static byte[] readFrame(InputStream in) throws IOException {
        final byte[] len = in.readNBytes(4);
        if (len.length < 4) {
            throw new IOException("eof");
        }
        final int n = ByteBuffer.wrap(len).getInt();
        final byte[] payload = in.readNBytes(n);
        if (payload.length < n) {
            throw new IOException("eof");
        }
        return payload;
    }

    private static void sleep(long ms) {
        try {
            TimeUnit.MILLISECONDS.sleep(ms);
        } catch (InterruptedException ignored) {
            // loop re-checks
        }
    }
}
