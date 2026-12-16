package org.apache.flink.table.runtime.functions.table.externalruntime;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentSkipListMap;
import java.util.concurrent.TimeUnit;

/**
 * The POST side of a stateful external function (see {@link ExternalRuntimeStateProtocol}): collects the
 * {@code STATE} frames the runtimes send after a {@code SNAPSHOT}, puts the ones of a checkpoint into POST's
 * checkpoint, and answers a runtime's {@code STATE_REQUEST} with the newest state it has of the key group. Reader
 * threads call {@link #onControlFrame}; the task thread calls {@link #takeCheckpoint} and {@link #restore}.
 */
final class ExternalRuntimeStatefulPost {

    private static final Logger LOG = LoggerFactory.getLogger(ExternalRuntimeStatefulPost.class);

    /** Writes a control frame back to the runtime the request came from. */
    interface Replier {
        void reply(int endpointIndex, byte[] frame) throws IOException;
    }

    /** The state of one key group after row {@code markerRowId}. */
    static final class GroupState {
        final long checkpointId;
        final long markerRowId;
        final String format;
        final byte[] state;

        GroupState(long checkpointId, long markerRowId, String format, byte[] state) {
            this.checkpointId = checkpointId;
            this.markerRowId = markerRowId;
            this.format = format;
            this.state = state;
        }
    }

    private final int keyGroups;
    private final long stateTimeoutNanos;
    private final ConcurrentHashMap<Integer, GroupState> latest = new ConcurrentHashMap<>();
    private final ConcurrentSkipListMap<Long, ConcurrentHashMap<Integer, GroupState>> byCheckpoint =
            new ConcurrentSkipListMap<>();

    ExternalRuntimeStatefulPost(int keyGroups, long stateTimeoutMs) {
        this.keyGroups = keyGroups;
        this.stateTimeoutNanos = Math.max(1L, stateTimeoutMs) * 1_000_000L;
    }

    /** Installs the key groups' state of the checkpoint POST was restored from. */
    void restore(int keyGroup, GroupState state) {
        latest.put(keyGroup, state);
    }

    /** Handles a control frame (payload without the length prefix) read from runtime {@code endpointIndex}. */
    void onControlFrame(int endpointIndex, byte[] payload, Replier replier) throws IOException {
        final int op = ExternalRuntimeStateProtocol.op(payload);
        switch (op) {
            case ExternalRuntimeStateProtocol.OP_STATE:
                {
                    final ExternalRuntimeStateProtocol.StateFrame f = ExternalRuntimeStateProtocol.decodeState(payload);
                    final GroupState gs = new GroupState(f.checkpointId, f.markerRowId, f.format, f.state);
                    if (f.checkpointId >= 0) { // -1: a released key group (planned migration)
                        byCheckpoint.computeIfAbsent(f.checkpointId, k -> new ConcurrentHashMap<>()).put(f.keyGroup, gs);
                    }
                    latest.merge(f.keyGroup, gs, (old, neu) -> neu.markerRowId >= old.markerRowId ? neu : old);
                    break;
                }
            case ExternalRuntimeStateProtocol.OP_SNAPSHOT_DONE:
                if (LOG.isDebugEnabled()) {
                    final long[] d = ExternalRuntimeStateProtocol.decodeSnapshotDone(payload);
                    LOG.debug("Runtime {}: snapshot {} done ({} key group(s)).", endpointIndex, d[0], d[2]);
                }
                break;
            case ExternalRuntimeStateProtocol.OP_STATE_REQUEST:
                {
                    final long[] req = ExternalRuntimeStateProtocol.decodeStateRequest(payload);
                    final int kg = (int) req[0];
                    final long minMarker = req[1];
                    if (hasStateAtLeast(kg, minMarker)) {
                        restore(endpointIndex, kg, minMarker, replier);
                    } else {
                        // planned migration: the released state is on its way on another connection
                        final Thread waiter =
                                new Thread(
                                        () -> awaitAndRestore(endpointIndex, kg, minMarker, replier),
                                        "external-runtime-post-restore-" + kg);
                        waiter.setDaemon(true);
                        waiter.start();
                    }
                    break;
                }
            default:
                LOG.warn("Runtime {} sent unexpected control op {} to POST; ignored.", endpointIndex, op);
        }
    }

    private boolean hasStateAtLeast(int kg, long minMarker) {
        if (minMarker < 0) {
            return true;
        }
        final GroupState gs = latest.get(kg);
        return gs != null && gs.markerRowId >= minMarker;
    }

    private void awaitAndRestore(int endpointIndex, int kg, long minMarker, Replier replier) {
        final long deadline = System.nanoTime() + stateTimeoutNanos;
        while (!hasStateAtLeast(kg, minMarker) && System.nanoTime() < deadline) {
            try {
                TimeUnit.MILLISECONDS.sleep(1L);
            } catch (InterruptedException e) {
                return;
            }
        }
        if (!hasStateAtLeast(kg, minMarker)) {
            LOG.warn(
                    "Key group {}: no state after row {} within {} ms (released runtime failed?); restoring the newest"
                            + " state, PRE replays the rows after it.",
                    kg,
                    minMarker,
                    stateTimeoutNanos / 1_000_000L);
        }
        try {
            restore(endpointIndex, kg, minMarker, replier);
        } catch (IOException e) {
            LOG.warn("Key group {}: RESTORE to runtime {} failed: {}", kg, endpointIndex, e.toString());
        }
    }

    private void restore(int endpointIndex, int kg, long minMarker, Replier replier) throws IOException {
        final GroupState gs = latest.get(kg);
        final byte[] frame =
                gs == null
                        ? ExternalRuntimeStateProtocol.restoreFrame(kg, -1L, "", null)
                        : ExternalRuntimeStateProtocol.restoreFrame(kg, gs.markerRowId, gs.format, gs.state);
        replier.reply(endpointIndex, frame);
        LOG.info(
                "Key group {} restored on runtime {} ({}).",
                kg,
                endpointIndex,
                gs == null
                        ? "initial state"
                        : "state after row " + gs.markerRowId
                                + (gs.checkpointId >= 0 ? ", checkpoint " + gs.checkpointId : ", released")
                                + (minMarker >= 0 ? ", migration" : ""));
    }

    /**
     * The state of every key group for {@code checkpointId}; waits for it up to the state timeout. Throws when a
     * key group is missing, which declines the checkpoint (PRE keeps its rows, so the next one can succeed).
     */
    Map<Integer, GroupState> takeCheckpoint(long checkpointId) throws IOException {
        final long deadline = System.nanoTime() + stateTimeoutNanos;
        while (true) {
            final ConcurrentHashMap<Integer, GroupState> states = byCheckpoint.get(checkpointId);
            final int have = states == null ? 0 : states.size();
            if (have >= keyGroups) {
                byCheckpoint.headMap(checkpointId, true).clear();
                return states;
            }
            if (System.nanoTime() >= deadline) {
                byCheckpoint.headMap(checkpointId, false).clear();
                throw new IOException(
                        "Checkpoint " + checkpointId + ": state of " + (keyGroups - have) + " of " + keyGroups
                                + " key group(s) missing after " + stateTimeoutNanos / 1_000_000L + " ms (runtime failover"
                                + " in progress?); declining the checkpoint.");
            }
            try {
                TimeUnit.MILLISECONDS.sleep(1L);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                throw new IOException("interrupted while waiting for the external state", e);
            }
        }
    }
}
