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

import org.apache.flink.table.data.GenericRowData;
import org.apache.flink.table.data.StringData;
import org.apache.flink.table.types.logical.BigIntType;
import org.apache.flink.table.types.logical.VarCharType;

import org.junit.jupiter.api.Test;

import java.io.ByteArrayOutputStream;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Tests for the stateful protocol helpers, the replay log and the state options. */
class ExternalRuntimeStateProtocolTest {

    @Test
    void testMurmur3ReferenceVectors() {
        assertThat(murmur("")).isEqualTo(0);
        assertThat(murmur("hello")).isEqualTo(0x248bfa47);
        assertThat(murmur("The quick brown fox jumps over the lazy dog")).isEqualTo(0x2e4ff723);
    }

    @Test
    void testKeyBytesAndGroup() {
        final GenericRowData row = GenericRowData.of(42L, StringData.fromString("ab"), null);
        final ByteArrayOutputStream out = new ByteArrayOutputStream();
        ExternalRuntimeStateProtocol.appendKeyBytes(out, row, 0, new BigIntType());
        ExternalRuntimeStateProtocol.appendKeyBytes(out, row, 1, new VarCharType(10));
        ExternalRuntimeStateProtocol.appendKeyBytes(out, row, 2, new BigIntType());
        assertThat(out.toByteArray())
                .containsExactly(1, 0, 0, 0, 0, 0, 0, 0, 42, 1, 0, 0, 0, 2, 'a', 'b', 0);
        final byte[] key = out.toByteArray();
        final int kg = ExternalRuntimeStateProtocol.keyGroup(key, key.length, 128);
        assertThat(kg).isBetween(0, 127);
        assertThat(kg).isEqualTo(Math.floorMod(ExternalRuntimeStateProtocol.murmur3x32(key, 0, key.length, 0), 128));
    }

    @Test
    void testControlFrames() throws Exception {
        final byte[] restore = ExternalRuntimeStateProtocol.restoreFrame(7, 99L, "fmt", new byte[] {1, 2});
        final ByteBuffer r = ByteBuffer.wrap(restore);
        assertThat(r.getInt()).isEqualTo(restore.length - 4);
        assertThat(r.getInt()).isEqualTo(ExternalRuntimeStateProtocol.OP_RESTORE);
        assertThat(r.getInt()).isEqualTo(7);
        assertThat(r.getLong()).isEqualTo(99L);
        assertThat(r.getInt()).isEqualTo(3);
        r.position(r.position() + 3);
        assertThat(r.getInt()).isEqualTo(2);

        final byte[] initial = ExternalRuntimeStateProtocol.restoreFrame(1, -1L, "", null);
        assertThat(ByteBuffer.wrap(initial, initial.length - 4, 4).getInt()).isEqualTo(-1);

        final ByteBuffer state = ByteBuffer.allocate(64);
        state.putInt(ExternalRuntimeStateProtocol.OP_STATE).putLong(5L).putLong(1234L).putInt(3);
        state.putInt(2).put("v1".getBytes(StandardCharsets.UTF_8)).putInt(3).put(new byte[] {9, 8, 7});
        final byte[] payload = java.util.Arrays.copyOf(state.array(), state.position());
        final ExternalRuntimeStateProtocol.StateFrame f = ExternalRuntimeStateProtocol.decodeState(payload);
        assertThat(f.checkpointId).isEqualTo(5L);
        assertThat(f.markerRowId).isEqualTo(1234L);
        assertThat(f.keyGroup).isEqualTo(3);
        assertThat(f.format).isEqualTo("v1");
        assertThat(f.state).containsExactly(9, 8, 7);
        assertThatThrownBy(() -> ExternalRuntimeStateProtocol.decodeState(java.util.Arrays.copyOf(payload, 30)))
                .isInstanceOf(java.io.IOException.class);

        final byte[] resume = ByteBuffer.allocate(16).putInt(ExternalRuntimeStateProtocol.OP_RESUME).putInt(4).putLong(77L).array();
        assertThat(ExternalRuntimeStateProtocol.decodeResume(resume)).containsExactly(4L, 77L);
    }

    @Test
    void testReplayLogTrimAndReplay() {
        final ExternalRuntimeReplayLog log = new ExternalRuntimeReplayLog();
        for (long id = 10; id < 3010; id++) {
            final byte[] f = frame(id, 200 + (int) (id % 50)); // ~290 rows per 64 KiB segment
            log.append(f, 0, f.length, id);
        }
        assertThat(log.rows()).isEqualTo(3000);
        assertThat(rowIds(log.framesAfter(2000))).hasSize(1009).startsWith(2001L).endsWith(3009L);
        assertThat(rowIds(log.framesAfter(-1))).hasSize(3000).startsWith(10L);
        assertThat(rowIds(log.framesAfter(3009))).isEmpty();

        log.trimThrough(1500);
        // whole segments only: everything after 1500 stays available
        assertThat(rowIds(log.framesAfter(1500))).hasSize(1509).startsWith(1501L);
        assertThat(log.rows()).isLessThan(3000).isGreaterThanOrEqualTo(1509);
        log.trimThrough(3009);
        assertThat(log.rows()).isZero();
        assertThat(log.bytes()).isZero();
    }

    @Test
    void testStateOptions() {
        final ExternalRuntimeTcpConfig none = ExternalRuntimeTcpConfig.from("runtimes=h:1;parallelism=auto");
        assertThat(none.isStateful()).isFalse();

        final ExternalRuntimeTcpConfig global =
                ExternalRuntimeTcpConfig.from("runtimes=h:1;parallelism=auto;state=global");
        assertThat(global.getStateMode()).isEqualTo(ExternalRuntimeTcpConfig.StateMode.GLOBAL);
        assertThat(global.getKeyGroups()).isEqualTo(1);

        final ExternalRuntimeTcpConfig keyed =
                ExternalRuntimeTcpConfig.from("runtimes=h:1;parallelism=auto;stateKey=auction,bidder;keyGroups=16");
        assertThat(keyed.getStateMode()).isEqualTo(ExternalRuntimeTcpConfig.StateMode.KEYED);
        assertThat(keyed.getStateKeyFieldNames()).containsExactly("auction", "bidder");
        assertThat(keyed.getKeyGroups()).isEqualTo(16);

        assertThat(ExternalRuntimeTcpConfig.from("runtimes=h:1;state=keyed;statekey=a").getKeyGroups())
                .isEqualTo(ExternalRuntimeTcpConfig.DEFAULT_KEY_GROUPS);
        assertThatThrownBy(() -> ExternalRuntimeTcpConfig.from("runtimes=h:1;state=keyed"))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> ExternalRuntimeTcpConfig.from("runtimes=h:1;state=global;statekey=a"))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> ExternalRuntimeTcpConfig.from("runtimes=h:1;state=sometimes"))
                .isInstanceOf(IllegalArgumentException.class);
    }

    private static int murmur(String s) {
        final byte[] b = s.getBytes(StandardCharsets.UTF_8);
        return ExternalRuntimeStateProtocol.murmur3x32(b, 0, b.length, 0);
    }

    /** A row frame: [len][op][rowId][padding]. */
    private static byte[] frame(long rowId, int padding) {
        final ByteBuffer b = ByteBuffer.allocate(4 + 4 + 8 + padding);
        b.putInt(4 + 8 + padding).putInt(0).putLong(rowId);
        return b.array();
    }

    private static List<Long> rowIds(List<byte[]> chunks) {
        final List<Long> ids = new java.util.ArrayList<>();
        for (byte[] c : chunks) {
            final ByteBuffer b = ByteBuffer.wrap(c);
            while (b.hasRemaining()) {
                final int len = b.getInt();
                final int start = b.position();
                b.getInt();
                ids.add(b.getLong());
                b.position(start + len);
            }
        }
        return ids;
    }
}
