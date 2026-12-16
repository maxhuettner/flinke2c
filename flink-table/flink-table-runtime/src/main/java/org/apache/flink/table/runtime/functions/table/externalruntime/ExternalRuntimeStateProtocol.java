package org.apache.flink.table.runtime.functions.table.externalruntime;

import org.apache.flink.table.data.DecimalData;
import org.apache.flink.table.data.RowData;
import org.apache.flink.table.data.StringData;
import org.apache.flink.table.data.TimestampData;
import org.apache.flink.table.types.logical.LogicalType;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.nio.charset.StandardCharsets;

/**
 * Stateful protocol between PRE, the external runtime and POST (flinke2c-runtime {@code src/state_protocol.rs}).
 * Control frames share the {@code [i32 len][payload]} framing and the connections of the row stream; their first
 * i32 is a negative op (a row starts with its {@code RowKind}, 0..3). All integers are big endian; {@code str} and
 * {@code bytes} are an i32 length (-1: none) and the bytes.
 *
 * <pre>
 * -1 ACK            POST -> runtime -> PRE  i64 rowId
 * -2 SNAPSHOT       PRE -> runtime          i64 checkpointId, i64 markerRowId
 * -3 STATE          runtime -> POST         i64 checkpointId, i64 markerRowId, i32 keyGroup, str format, bytes state
 * -4 SNAPSHOT_DONE  runtime -> POST         i64 checkpointId, i64 markerRowId, i32 n, n x i32 keyGroup
 * -5 ADOPT          PRE -> runtime          i32 keyGroup, i64 minMarkerRowId (-1: any state)
 * -6 STATE_REQUEST  runtime -> POST         i32 keyGroup [, i64 minMarkerRowId]
 * -7 RESTORE        POST -> runtime         i32 keyGroup, i64 markerRowId, str format, bytes state (-1: initial)
 * -8 RESUME         runtime -> PRE          i32 keyGroup, i64 markerRowId
 * -9 RELEASE        PRE -> runtime          i32 keyGroup, i64 markerRowId
 * -10 LEAVING       runtime -> PRE          (none)
 * </pre>
 *
 * <p>Planned migration of a key group from runtime A to B (scale out, or A leaving on SIGTERM): {@code RELEASE(kg,
 * m)} to A, which sends the key group's state as {@code STATE} with checkpoint id -1 and marker m to POST and drops
 * it; {@code ADOPT(kg, m)} to B, whose {@code STATE_REQUEST} POST answers once it has a state with marker >= m (after
 * the state timeout with the newest it has, and PRE replays more rows).
 *
 * <p>Keyed rows carry their key group as i32 after {@code __rowId}. The key group of a row is
 * {@code floorMod(murmur3_32(keyBytes, seed 0), keyGroups)}, with {@code keyBytes} the concatenation, per key field,
 * of a null marker byte (0: null, 1: value) and the value: integers, DATE, TIME and TIMESTAMP (epoch millis) as i64,
 * BOOLEAN as one byte, FLOAT/DOUBLE as the i64 bits of the double, CHAR/VARCHAR as i32 length + UTF-8, DECIMAL as
 * i32 length + unscaled two's-complement bytes. NES computes the same function.
 */
final class ExternalRuntimeStateProtocol {

    static final int OP_ACK = -1;
    static final int OP_SNAPSHOT = -2;
    static final int OP_STATE = -3;
    static final int OP_SNAPSHOT_DONE = -4;
    static final int OP_ADOPT = -5;
    static final int OP_STATE_REQUEST = -6;
    static final int OP_RESTORE = -7;
    static final int OP_RESUME = -8;
    static final int OP_RELEASE = -9;
    static final int OP_LEAVING = -10;
    static final long NO_MIN_MARKER = -1L;

    /** Offset of {@code __rowId} in a row frame including its length prefix. */
    static final int FRAME_ROW_ID_OFFSET = 8;

    private ExternalRuntimeStateProtocol() {}

    // ---------------------------------------------------------------- frames (with length prefix)

    static byte[] snapshotFrame(long checkpointId, long markerRowId) {
        final byte[] f = new byte[4 + 20];
        int p = putInt(f, 0, 20);
        p = putInt(f, p, OP_SNAPSHOT);
        p = putLong(f, p, checkpointId);
        putLong(f, p, markerRowId);
        return f;
    }

    static byte[] adoptFrame(int keyGroup, long minMarkerRowId) {
        final byte[] f = new byte[4 + 16];
        int p = putInt(f, 0, 16);
        p = putInt(f, p, OP_ADOPT);
        p = putInt(f, p, keyGroup);
        putLong(f, p, minMarkerRowId);
        return f;
    }

    static byte[] releaseFrame(int keyGroup, long markerRowId) {
        final byte[] f = new byte[4 + 16];
        int p = putInt(f, 0, 16);
        p = putInt(f, p, OP_RELEASE);
        p = putInt(f, p, keyGroup);
        putLong(f, p, markerRowId);
        return f;
    }

    /** RESTORE; {@code state == null} installs the initial state. */
    static byte[] restoreFrame(int keyGroup, long markerRowId, String format, byte[] state) {
        final byte[] fmt = format.getBytes(StandardCharsets.UTF_8);
        final int len = 4 + 4 + 8 + 4 + fmt.length + 4 + (state == null ? 0 : state.length);
        final byte[] f = new byte[4 + len];
        int p = putInt(f, 0, len);
        p = putInt(f, p, OP_RESTORE);
        p = putInt(f, p, keyGroup);
        p = putLong(f, p, markerRowId);
        p = putInt(f, p, fmt.length);
        System.arraycopy(fmt, 0, f, p, fmt.length);
        p += fmt.length;
        if (state == null) {
            putInt(f, p, -1);
        } else {
            p = putInt(f, p, state.length);
            System.arraycopy(state, 0, f, p, state.length);
        }
        return f;
    }

    // ---------------------------------------------------------------- payload decoding (without length prefix)

    static int op(byte[] payload) {
        return getInt(payload, 0);
    }

    /** A {@code STATE} frame. */
    static final class StateFrame {
        final long checkpointId;
        final long markerRowId;
        final int keyGroup;
        final String format;
        final byte[] state;

        StateFrame(long checkpointId, long markerRowId, int keyGroup, String format, byte[] state) {
            this.checkpointId = checkpointId;
            this.markerRowId = markerRowId;
            this.keyGroup = keyGroup;
            this.format = format;
            this.state = state;
        }
    }

    static StateFrame decodeState(byte[] payload) throws IOException {
        expectOp(payload, OP_STATE, 4 + 8 + 8 + 4 + 4);
        final long checkpointId = getLong(payload, 4);
        final long marker = getLong(payload, 12);
        final int keyGroup = getInt(payload, 20);
        int p = 24;
        final int fmtLen = getInt(payload, p);
        p += 4;
        checkLen(payload, p, fmtLen);
        final String format = new String(payload, p, fmtLen, StandardCharsets.UTF_8);
        p += fmtLen;
        checkLen(payload, p, 4);
        final int stateLen = getInt(payload, p);
        p += 4;
        checkLen(payload, p, stateLen);
        final byte[] state = new byte[stateLen];
        System.arraycopy(payload, p, state, 0, stateLen);
        return new StateFrame(checkpointId, marker, keyGroup, format, state);
    }

    /** {@code STATE_REQUEST}: {keyGroup, minMarkerRowId}. */
    static long[] decodeStateRequest(byte[] payload) throws IOException {
        expectOp(payload, OP_STATE_REQUEST, 8);
        return new long[] {getInt(payload, 4), payload.length >= 16 ? getLong(payload, 8) : NO_MIN_MARKER};
    }

    /** {@code RESUME}: {keyGroup, markerRowId}. */
    static long[] decodeResume(byte[] payload) throws IOException {
        expectOp(payload, OP_RESUME, 16);
        return new long[] {getInt(payload, 4), getLong(payload, 8)};
    }

    /** {@code SNAPSHOT_DONE}: {checkpointId, markerRowId, number of key groups}. */
    static long[] decodeSnapshotDone(byte[] payload) throws IOException {
        expectOp(payload, OP_SNAPSHOT_DONE, 24);
        return new long[] {getLong(payload, 4), getLong(payload, 12), getInt(payload, 20)};
    }

    private static void expectOp(byte[] payload, int op, int minLen) throws IOException {
        if (payload.length < minLen || getInt(payload, 0) != op) {
            throw new IOException(
                    "expected control op " + op + " (" + minLen + "+ bytes), got "
                            + (payload.length >= 4 ? getInt(payload, 0) : -999) + " with " + payload.length + " bytes");
        }
    }

    private static void checkLen(byte[] payload, int pos, int len) throws IOException {
        if (len < 0 || pos + len > payload.length) {
            throw new IOException("truncated control frame");
        }
    }

    // ---------------------------------------------------------------- key groups

    /** Appends the canonical key bytes of one key field (see the class comment). */
    static void appendKeyBytes(ByteArrayOutputStream out, RowData row, int field, LogicalType type) {
        if (row.isNullAt(field)) {
            out.write(0);
            return;
        }
        out.write(1);
        switch (type.getTypeRoot()) {
            case TINYINT:
                writeLong(out, row.getByte(field));
                break;
            case SMALLINT:
                writeLong(out, row.getShort(field));
                break;
            case INTEGER:
            case DATE:
            case TIME_WITHOUT_TIME_ZONE:
                writeLong(out, row.getInt(field));
                break;
            case BIGINT:
                writeLong(out, row.getLong(field));
                break;
            case BOOLEAN:
                out.write(row.getBoolean(field) ? 1 : 0);
                break;
            case FLOAT:
                writeLong(out, Double.doubleToLongBits(row.getFloat(field)));
                break;
            case DOUBLE:
                writeLong(out, Double.doubleToLongBits(row.getDouble(field)));
                break;
            case CHAR:
            case VARCHAR:
                {
                    final StringData s = row.getString(field);
                    final byte[] b = s.toBytes();
                    writeInt(out, b.length);
                    out.write(b, 0, b.length);
                    break;
                }
            case DECIMAL:
                {
                    final int precision = org.apache.flink.table.types.logical.utils.LogicalTypeChecks.getPrecision(type);
                    final int scale = org.apache.flink.table.types.logical.utils.LogicalTypeChecks.getScale(type);
                    final DecimalData d = row.getDecimal(field, precision, scale);
                    final byte[] b = d.toBigDecimal().unscaledValue().toByteArray();
                    writeInt(out, b.length);
                    out.write(b, 0, b.length);
                    break;
                }
            case TIMESTAMP_WITHOUT_TIME_ZONE:
            case TIMESTAMP_WITH_LOCAL_TIME_ZONE:
                {
                    final int precision = org.apache.flink.table.types.logical.utils.LogicalTypeChecks.getPrecision(type);
                    final TimestampData ts = row.getTimestamp(field, precision);
                    writeLong(out, ts.getMillisecond());
                    break;
                }
            default:
                throw new IllegalArgumentException("unsupported state key type " + type);
        }
    }

    static boolean isSupportedKeyType(LogicalType type) {
        switch (type.getTypeRoot()) {
            case TINYINT:
            case SMALLINT:
            case INTEGER:
            case DATE:
            case TIME_WITHOUT_TIME_ZONE:
            case BIGINT:
            case BOOLEAN:
            case FLOAT:
            case DOUBLE:
            case CHAR:
            case VARCHAR:
            case DECIMAL:
            case TIMESTAMP_WITHOUT_TIME_ZONE:
            case TIMESTAMP_WITH_LOCAL_TIME_ZONE:
                return true;
            default:
                return false;
        }
    }

    static int keyGroup(byte[] keyBytes, int len, int keyGroups) {
        return Math.floorMod(murmur3x32(keyBytes, 0, len, 0), keyGroups);
    }

    /** MurmurHash3 x86 32-bit. */
    static int murmur3x32(byte[] data, int offset, int len, int seed) {
        final int c1 = 0xcc9e2d51;
        final int c2 = 0x1b873593;
        int h1 = seed;
        final int end = offset + (len & ~3);
        int i = offset;
        for (; i < end; i += 4) {
            int k1 = (data[i] & 0xff) | ((data[i + 1] & 0xff) << 8) | ((data[i + 2] & 0xff) << 16) | (data[i + 3] << 24);
            k1 *= c1;
            k1 = Integer.rotateLeft(k1, 15);
            k1 *= c2;
            h1 ^= k1;
            h1 = Integer.rotateLeft(h1, 13);
            h1 = h1 * 5 + 0xe6546b64;
        }
        int k1 = 0;
        switch (len & 3) {
            case 3:
                k1 ^= (data[i + 2] & 0xff) << 16;
                // fall through
            case 2:
                k1 ^= (data[i + 1] & 0xff) << 8;
                // fall through
            case 1:
                k1 ^= data[i] & 0xff;
                k1 *= c1;
                k1 = Integer.rotateLeft(k1, 15);
                k1 *= c2;
                h1 ^= k1;
                break;
            default:
                break;
        }
        h1 ^= len;
        h1 ^= h1 >>> 16;
        h1 *= 0x85ebca6b;
        h1 ^= h1 >>> 13;
        h1 *= 0xc2b2ae35;
        h1 ^= h1 >>> 16;
        return h1;
    }

    // ---------------------------------------------------------------- big-endian helpers

    static int putInt(byte[] b, int p, int v) {
        b[p] = (byte) (v >>> 24);
        b[p + 1] = (byte) (v >>> 16);
        b[p + 2] = (byte) (v >>> 8);
        b[p + 3] = (byte) v;
        return p + 4;
    }

    static int putLong(byte[] b, int p, long v) {
        putInt(b, p, (int) (v >>> 32));
        putInt(b, p + 4, (int) v);
        return p + 8;
    }

    static int getInt(byte[] b, int p) {
        return ((b[p] & 0xff) << 24) | ((b[p + 1] & 0xff) << 16) | ((b[p + 2] & 0xff) << 8) | (b[p + 3] & 0xff);
    }

    static long getLong(byte[] b, int p) {
        return ((long) getInt(b, p) << 32) | (getInt(b, p + 4) & 0xffffffffL);
    }

    private static void writeInt(ByteArrayOutputStream out, int v) {
        out.write(v >>> 24);
        out.write(v >>> 16);
        out.write(v >>> 8);
        out.write(v);
    }

    private static void writeLong(ByteArrayOutputStream out, long v) {
        writeInt(out, (int) (v >>> 32));
        writeInt(out, (int) v);
    }
}
