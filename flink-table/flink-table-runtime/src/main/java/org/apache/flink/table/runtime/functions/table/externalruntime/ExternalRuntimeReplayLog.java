package org.apache.flink.table.runtime.functions.table.externalruntime;

import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;

/**
 * Row frames of one key group since the last completed checkpoint, in rowId order (stateful PRE). Replayed to a
 * new owner after a runtime failure (rows after the restored state's marker); rows of a key group that waits for
 * {@code RESUME} are only appended here, so the log is also the hold buffer. Not thread-safe: PRE's task thread
 * owns it.
 */
final class ExternalRuntimeReplayLog {

    private static final int SEGMENT_BYTES = 64 * 1024;

    private final ArrayDeque<Segment> segments = new ArrayDeque<>();
    private long bytes;
    private long rows;

    /** Appends one frame (with its length prefix) of row {@code rowId}; row ids must increase. */
    void append(byte[] frame, int offset, int len, long rowId) {
        Segment tail = segments.peekLast();
        if (tail == null || tail.size + len > tail.data.length) {
            tail = new Segment(Math.max(SEGMENT_BYTES, len));
            segments.addLast(tail);
        }
        if (tail.count == 0) {
            tail.firstRowId = rowId;
        }
        System.arraycopy(frame, offset, tail.data, tail.size, len);
        tail.size += len;
        tail.lastRowId = rowId;
        tail.count++;
        bytes += len;
        rows++;
    }

    /** Drops rows up to and including {@code rowId} (whole segments; a partly covered one stays). */
    void trimThrough(long rowId) {
        Segment head;
        while ((head = segments.peekFirst()) != null && head.count > 0 && head.lastRowId <= rowId) {
            segments.pollFirst();
            bytes -= head.size;
            rows -= head.count;
        }
    }

    /** Frames of the rows after {@code rowId}, in order, as chunks to send. */
    List<byte[]> framesAfter(long rowId) {
        final List<byte[]> out = new ArrayList<>();
        for (Segment s : segments) {
            if (s.count == 0 || s.lastRowId <= rowId) {
                continue;
            }
            int from = 0;
            if (s.firstRowId <= rowId) {
                while (from < s.size) {
                    final int len = 4 + ExternalRuntimeStateProtocol.getInt(s.data, from);
                    if (ExternalRuntimeStateProtocol.getLong(s.data, from + ExternalRuntimeStateProtocol.FRAME_ROW_ID_OFFSET)
                            > rowId) {
                        break;
                    }
                    from += len;
                }
            }
            if (from < s.size) {
                out.add(Arrays.copyOfRange(s.data, from, s.size));
            }
        }
        return out;
    }

    long bytes() {
        return bytes;
    }

    long rows() {
        return rows;
    }

    private static final class Segment {
        final byte[] data;
        int size;
        int count;
        long firstRowId;
        long lastRowId;

        Segment(int capacity) {
            this.data = new byte[capacity];
        }
    }
}
