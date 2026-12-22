package org.apache.flink.table.runtime.functions.table.externalruntime;

import org.apache.flink.annotation.Internal;
import org.apache.flink.api.common.state.ListState;
import org.apache.flink.api.common.state.ListStateDescriptor;
import org.apache.flink.api.common.typeinfo.TypeHint;
import org.apache.flink.api.common.typeinfo.TypeInformation;
import org.apache.flink.runtime.state.StateInitializationContext;
import org.apache.flink.runtime.state.StateSnapshotContext;
import org.apache.flink.streaming.runtime.streamrecord.StreamRecord;
import org.apache.flink.table.data.GenericRowData;
import org.apache.flink.table.data.RowData;
import org.apache.flink.table.runtime.functions.table.externalruntime.ExternalRuntimeBinaryCodec.WireType;
import org.apache.flink.table.types.logical.LogicalType;
import org.apache.flink.table.types.logical.RowType;
import org.apache.flink.types.RowKind;

import javax.annotation.Nullable;

import it.unimi.dsi.fastutil.longs.Long2ObjectOpenHashMap;

import java.io.BufferedInputStream;
import java.io.BufferedOutputStream;
import java.io.ByteArrayOutputStream;
import java.io.EOFException;
import java.io.IOException;
import java.io.OutputStream;
import java.net.InetSocketAddress;
import java.net.Socket;
import java.net.SocketTimeoutException;
import java.nio.ByteBuffer;
import java.nio.channels.SelectionKey;
import java.nio.channels.Selector;
import java.nio.channels.SocketChannel;
import java.nio.charset.StandardCharsets;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Iterator;
import java.util.List;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;

/**
 * POST: receives processed rows from the external runtime and merges them into
 * incoming rows.
 */
@Internal
public final class ExternalRuntimePostOperator extends ExternalRuntimeOperator {

    private static final long serialVersionUID = 1L;
    private static final int MAX_FRAME_BYTES = 100_000_000;
    private static final long ROUTING_HINT_RECENCY_ROWS = 65_536L;
    private static final int DYNAMIC_MISSING_ROW_TIMEOUT_MS = 500;
    private static final long MISSING_BATCH_NO_PROGRESS_TIMEOUT_MS = 5_000L;

    private transient List<ExternalRuntimeTcpConfig.ExternalRuntimeEndpoint> endpoints;
    private transient List<BufferedInputStream> ins;
    private transient List<BufferedOutputStream> outs;
    private transient List<Socket> sockets;
    private transient List<SocketChannel> channels;
    private transient List<ChannelFrameState> channelFrameStates;
    private transient Selector selector;
    private transient long expectedRowId;
    private transient Long2ObjectOpenHashMap<ResponseBlock> dynamicBlockBuffer;
    private transient boolean dynamicRoutingEnabled;
    private transient long[] endpointReconnectAtNanos;
    private transient String configJson;
    private transient boolean reuseObjects;
    private transient GenericRowData reuseRow;
    private transient byte[] frameBuf;
    private transient int frameDataPos;
    private transient int frameDataCount;
    private transient StreamRecord<RowData> reuseStreamRecord;
    private transient int cachedConnectedCount;
    private transient ArrayDeque<Integer> readyEndpointQueue;
    private transient boolean[] readyEndpointQueued;
    private transient int lastFrameLen;
    private transient int routingWidthHint;
    private transient long[] lastMatchedTargetRowIdByEndpoint;
    private transient boolean threadedReadEnabled;
    private transient ArrayBlockingQueue<ResponseChunk> asyncResponseQueue;
    // Dynamic routing: the responses of each runtime in arrival order (rowIds increasing); a row that
    // breaks the order (a replay after a reconnect) goes to bufferedResults instead.
    private transient ResponseFifo[] responseFifos;
    private transient int fifoFrames;
    private transient int lastMatchedFifo;
    // the row POST emits for rows the reader threads decoded (points into a chunk)
    private transient org.apache.flink.table.data.binary.BinaryRowData decodedRow;
    private transient List<Thread> responseReaderThreads;
    private transient volatile boolean responseReadersRunning;
    private transient AtomicReference<IOException> asyncReadFailure;
    private transient boolean consecutiveMissingSkipMode;
    private transient long lastSkippedMissingRowId;
    private transient ConcurrentMap<Long, ResponseBlock> bufferedResults;
    private transient ListState<BufferedResultState> bufferedResultsState;
    private transient ListState<Long> expectedRowIdState;
    private transient List<ArrayBlockingQueue<Long>> ackQueues;
    private transient List<Thread> ackWriterThreads;
    private transient volatile boolean ackWritersRunning;
    private transient ExternalRuntimeAckTracker ackTracker;
    // binary decode path: rows are written into a reused BinaryRowData
    private transient boolean binaryDecode;
    private transient org.apache.flink.table.data.binary.BinaryRowData binaryRow;
    private transient org.apache.flink.table.data.writer.BinaryRowWriter binaryWriter;
    private transient LogicalType[] resultTargetTypes;
    private transient Thread ackBroadcastThread;
    private transient volatile boolean ackBroadcastRunning;
    // Stateful functions: see ExternalRuntimeStatefulPost
    private transient ExternalRuntimeStatefulPost statefulPost;
    private transient ListState<ExternalStateEntry> externalState;

    /** A reader thread hands over up to this many frames (or bytes) at once. */
    private static final int CHUNK_MAX_FRAMES = 1024;
    private static final int CHUNK_MAX_BYTES = 256 * 1024;

    private static final int ACK_FRAME_LEN = 12;
    private static final int ACK_OP = -1;
    private static final long ACK_FLUSH_LINGER_MS = 1L;
    private static final long ACK_BROADCAST_POLL_SLEEP_NANOS = 1_000_000L;

    public ExternalRuntimePostOperator(String conf, RowType rowType) {
        this(conf, rowType, rowType);
    }

    public ExternalRuntimePostOperator(String conf, RowType inputRowType, @Nullable RowType resultRowType) {
        super(conf, inputRowType, resultRowType);
    }

    @Override
    public void initializeState(StateInitializationContext context) throws Exception {
        super.initializeState(context);
        bufferedResultsState =
                context.getOperatorStateStore()
                        .getListState(
                                new ListStateDescriptor<>(
                                        "external-runtime-post-buffered-results",
                                        TypeInformation.of(new TypeHint<BufferedResultState>() {})));
        expectedRowIdState =
                context.getOperatorStateStore()
                        .getListState(
                                new ListStateDescriptor<>(
                                        "external-runtime-post-expected-row-id",
                                        TypeInformation.of(Long.class)));

        this.bufferedResults = new ConcurrentHashMap<>();
        this.expectedRowId = 0L;

        externalState =
                context.getOperatorStateStore()
                        .getUnionListState(
                                new ListStateDescriptor<>(
                                        "external-runtime-post-function-state",
                                        TypeInformation.of(new TypeHint<ExternalStateEntry>() {})));
        if (tcpConfig == null) {
            tcpConfig = ExternalRuntimeTcpConfig.from(conf);
        }
        if (tcpConfig.isStateful()) {
            statefulPost = new ExternalRuntimeStatefulPost(tcpConfig.getKeyGroups(), tcpConfig.getStateTimeoutMs());
            if (context.isRestored()) {
                final int subtask = getRuntimeContext().getTaskInfo().getIndexOfThisSubtask();
                int restored = 0;
                for (ExternalStateEntry e : externalState.get()) {
                    if (e != null && e.subtask == subtask) {
                        statefulPost.restore(
                                e.keyGroup,
                                new ExternalRuntimeStatefulPost.GroupState(e.checkpointId, e.markerRowId, e.format, e.state));
                        restored++;
                    }
                }
                LOG.info("ExternalRuntimePostOperator restored the external state of {} key group(s).", restored);
            }
        }

        if (context.isRestored()) {
            for (Long restoredExpectedRowId : expectedRowIdState.get()) {
                if (restoredExpectedRowId != null) {
                    this.expectedRowId = restoredExpectedRowId;
                }
            }
            for (BufferedResultState restoredBufferedResult : bufferedResultsState.get()) {
                if (restoredBufferedResult == null || restoredBufferedResult.payload == null) {
                    continue;
                }
                bufferedResults.put(
                        restoredBufferedResult.rowId,
                        new ResponseBlock(restoredBufferedResult.rowId, restoredBufferedResult.payload, -1));
            }
        }
    }

    @Override
    public void snapshotState(StateSnapshotContext context) throws Exception {
        super.snapshotState(context);
        if (!dynamicRoutingEnabled) {
            bufferedResultsState.update(java.util.Collections.emptyList());
            expectedRowIdState.update(java.util.Collections.singletonList(0L));
            return;
        }
        drainAsyncQueueIntoBufferedResults();
        flushPendingAcks(true);

        if (statefulPost != null) {
            final int subtask = getRuntimeContext().getTaskInfo().getIndexOfThisSubtask();
            final List<ExternalStateEntry> entries = new ArrayList<>(tcpConfig.getKeyGroups());
            for (java.util.Map.Entry<Integer, ExternalRuntimeStatefulPost.GroupState> e
                    : statefulPost.takeCheckpoint(context.getCheckpointId()).entrySet()) {
                final ExternalRuntimeStatefulPost.GroupState gs = e.getValue();
                entries.add(new ExternalStateEntry(subtask, e.getKey(), gs.checkpointId, gs.markerRowId, gs.format, gs.state));
            }
            externalState.update(entries);
        }

        final List<BufferedResultState> bufferedSnapshot = new ArrayList<>(bufferedResults.size() + fifoFrames);
        for (ResponseBlock responseBlock : bufferedResults.values()) {
            bufferedSnapshot.add(
                    new BufferedResultState(responseBlock.rowId, responseBlock.payload));
        }
        if (responseFifos != null) {
            for (ResponseFifo fifo : responseFifos) {
                for (ResponseChunk chunk : fifo.chunks) {
                    for (int i = chunk.next; i < chunk.count; i++) {
                        if (chunk.rowIds[i] >= expectedRowId && !bufferedResults.containsKey(chunk.rowIds[i])) {
                            bufferedSnapshot.add(new BufferedResultState(chunk.rowIds[i], chunk.copyFrame(i)));
                        }
                    }
                }
            }
        }
        bufferedResultsState.update(bufferedSnapshot);
        expectedRowIdState.update(java.util.Collections.singletonList(expectedRowId));
    }

    @Override
    protected Role role() {
        return Role.POST;
    }

    @Override
    protected void openInternal() throws Exception {
        final int subtaskIndex = getRuntimeContext().getTaskInfo().getIndexOfThisSubtask();
        final int totalSubtasks = getRuntimeContext().getTaskInfo().getNumberOfParallelSubtasks();
        this.endpoints = tcpConfig.selectEndpoints(subtaskIndex, totalSubtasks);
        this.dynamicRoutingEnabled = tcpConfig.isAutoParallelismEnabled();
        this.threadedReadEnabled = dynamicRoutingEnabled;
        this.ins = new ArrayList<>(endpoints.size());
        this.outs = new ArrayList<>(endpoints.size());
        this.sockets = new ArrayList<>(endpoints.size());
        this.channels = dynamicRoutingEnabled && !threadedReadEnabled ? new ArrayList<>(endpoints.size()) : null;
        this.channelFrameStates =
                dynamicRoutingEnabled && !threadedReadEnabled ? new ArrayList<>(endpoints.size()) : null;
        this.selector = dynamicRoutingEnabled && !threadedReadEnabled ? Selector.open() : null;
        this.readyEndpointQueue =
                dynamicRoutingEnabled && !threadedReadEnabled ? new ArrayDeque<>() : null;
        this.readyEndpointQueued =
                dynamicRoutingEnabled && !threadedReadEnabled ? new boolean[endpoints.size()] : null;
        this.lastMatchedTargetRowIdByEndpoint = dynamicRoutingEnabled ? new long[endpoints.size()] : null;
        this.endpointReconnectAtNanos = new long[endpoints.size()];
        this.cachedConnectedCount = 0;
        this.configJson = buildConfigJson();
        this.asyncResponseQueue =
                threadedReadEnabled
                        ? new ArrayBlockingQueue<>(
                                Math.max(64, tcpConfig.getReorderMaxBuffer() * 2 / CHUNK_MAX_FRAMES))
                        : null;
        this.responseFifos = threadedReadEnabled ? new ResponseFifo[endpoints.size()] : null;
        if (responseFifos != null) {
            for (int i = 0; i < responseFifos.length; i++) {
                responseFifos[i] = new ResponseFifo();
            }
        }
        this.fifoFrames = 0;
        this.lastMatchedFifo = 0;
        this.responseReaderThreads = threadedReadEnabled ? new ArrayList<>(endpoints.size()) : null;
        this.responseReadersRunning = threadedReadEnabled;
        this.asyncReadFailure = threadedReadEnabled ? new AtomicReference<>() : null;
        this.consecutiveMissingSkipMode = false;
        this.lastSkippedMissingRowId = -1L;
        this.ackQueues = dynamicRoutingEnabled ? new ArrayList<>(endpoints.size()) : null;
        this.ackWriterThreads = dynamicRoutingEnabled ? new ArrayList<>(endpoints.size()) : null;
        this.ackWritersRunning = dynamicRoutingEnabled;
        this.ackTracker =
                dynamicRoutingEnabled
                        ? new ExternalRuntimeAckTracker(
                                tcpConfig.getAckEveryRows(),
                                tcpConfig.getAckFlushTimeoutMs(),
                                tcpConfig.getReorderMaxBuffer())
                        : null;
        this.ackBroadcastThread = null;
        this.ackBroadcastRunning = dynamicRoutingEnabled;
        if (dynamicRoutingEnabled && bufferedResults == null) {
            this.bufferedResults = new ConcurrentHashMap<>();
        } else if (!dynamicRoutingEnabled) {
            this.bufferedResults = null;
        }

        for (int i = 0; i < endpoints.size(); i++) {
            ins.add(null);
            outs.add(null);
            sockets.add(null);
            if (ackQueues != null) {
                ackQueues.add(new ArrayBlockingQueue<>(Math.max(1024, tcpConfig.getReorderMaxBuffer())));
            }
            if (dynamicRoutingEnabled && !threadedReadEnabled) {
                channels.add(null);
                channelFrameStates.add(new ChannelFrameState());
            }
            endpointReconnectAtNanos[i] = 0L;
            if (dynamicRoutingEnabled) {
                lastMatchedTargetRowIdByEndpoint[i] = -1L;
            }
        }

        for (int i = 0; i < endpoints.size(); i++) {
            try {
                connectEndpoint(i);
            } catch (IOException e) {
                if (!dynamicRoutingEnabled) {
                    throw e;
                }
                endpointReconnectAtNanos[i] = System.nanoTime()
                        + tcpConfig.getFailoverReconnectBackoffMs() * 1_000_000L;
                LOG.warn(
                        "ExternalRuntimePostOperator could not connect to endpoint {}:{} at open; will retry.",
                        endpoints.get(i).getHost(),
                        endpoints.get(i).getReceivePort(),
                        e);
            }
        }
        if (cachedConnectedCount == 0) {
            throw new IOException("ExternalRuntimePostOperator could not connect to any runtime endpoint.");
        }

        this.reuseObjects = getRuntimeContext().isObjectReuseEnabled();

        this.codec = new ExternalRuntimeBinaryCodec(
                true,
                null,
                null,
                null,
                null,
                null,
                null,
                resultWireTypes,
                resultReadTypes.toArray(new LogicalType[0]),
                resultFieldTypes.toArray(new LogicalType[0]),
                reuseObjects);

        initBinaryDecode();
        this.decodedRow =
                binaryDecode ? new org.apache.flink.table.data.binary.BinaryRowData(resultTargetTypes.length) : null;
        if (reuseObjects) {
            this.reuseRow = new GenericRowData(resultFieldTypes.size());
            this.reuseStreamRecord = new StreamRecord<>(null);
        }

        this.frameBuf = new byte[tcpConfig.getBufferSize()];

        if (!dynamicRoutingEnabled) {
            this.expectedRowId = 0L;
        }
        if (dynamicRoutingEnabled) {
            this.dynamicBlockBuffer = new Long2ObjectOpenHashMap<>();
        } else {
            this.dynamicBlockBuffer = null;
        }
        this.lastFrameLen = 0;
        this.routingWidthHint = dynamicRoutingEnabled ? 1 : 0;
        if (threadedReadEnabled) {
            startResponseReaderThreads();
            startAckWriterThreads();
            startAckBroadcastThread();
        }

        LOG.info(
                "ExternalRuntimePostOperator connected to {} runtime(s) (rowType={}, sentConfigBytes={})",
                connectedEndpointCount(),
                inputRowType,
                configJson.getBytes(StandardCharsets.UTF_8).length);
    }

    @Override
    protected RowData processRow(RowData inRow) throws Exception {
        throw new UnsupportedOperationException(
                "ExternalRuntimePostOperator emits counted responses via processElementInternal.");
    }

    @Override
    protected void processElementInternal(StreamRecord<RowData> element) throws Exception {
        final RowData inRow = element.getValue();
        final RowKind fallbackKind = inRow.getRowKind();
        final long timestamp = element.hasTimestamp() ? element.getTimestamp() : 0L;
        if (!dynamicRoutingEnabled) {
            if (ins == null || ins.isEmpty()) {
                throw new IOException("ExternalRuntimePostOperator input stream not initialized");
            }
            final int endpointIndex = tcpConfig.selectEndpointIndex(expectedRowId, ins.size());
            readAndEmitBlock(endpointIndex, fallbackKind, expectedRowId, timestamp);
            expectedRowId++;
            return;
        }

        final long targetRowId = expectedRowId;
        if (emitIfAvailable(targetRowId, fallbackKind, timestamp)) {
            expectedRowId++;
            return;
        }

        long waitStartNanos = System.nanoTime();
        while (true) {
            final IOException failure =
                    asyncReadFailure == null ? null : asyncReadFailure.getAndSet(null);
            if (failure != null && connectedEndpointCount() <= 0) {
                throw failure;
            }

            final ResponseChunk chunk;
            try {
                chunk = asyncResponseQueue.poll(10L, TimeUnit.MILLISECONDS);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                throw new IOException("Interrupted while waiting for async response block.", e);
            }
            if (chunk == null) {
                if (emitIfAvailable(targetRowId, fallbackKind, timestamp)) {
                    expectedRowId++;
                    return;
                }
                final long nowNanos = System.nanoTime();
                if (nowNanos - waitStartNanos >= missingBatchNoProgressTimeoutNanos()) {
                    // Never skip and never fail the job: PRE replays every un-acked batch, so the
                    // block arrives once a runtime is reachable again.
                    LOG.warn(
                            "ExternalRuntimePostOperator still waiting for batch with firstRowId={} ({} connected runtime(s)).",
                            targetRowId,
                            connectedEndpointCount());
                    waitStartNanos = nowNanos;
                }
                continue;
            }
            acceptChunk(chunk);
            // take what else is queued without blocking, fewer wake-ups of the reader threads
            for (int i = 0; i < 64; i++) {
                final ResponseChunk more = asyncResponseQueue.poll();
                if (more == null) {
                    break;
                }
                acceptChunk(more);
            }

            if (emitIfAvailable(targetRowId, fallbackKind, timestamp)) {
                expectedRowId++;
                return;
            }
            waitStartNanos = Math.max(waitStartNanos, System.nanoTime());
        }
    }

    /**
     * Emits the response of {@code targetRowId} if it has arrived: from bufferedResults (restored or
     * out-of-order rows) or from the head of a runtime's FIFO. Each FIFO is in increasing rowId order,
     * so its head is its smallest row; heads below the target are duplicates (a replayed batch that
     * was answered twice) and are dropped.
     */
    private boolean emitIfAvailable(long targetRowId, RowKind fallbackKind, long timestamp)
            throws IOException {
        if (!bufferedResults.isEmpty()) {
            final ResponseBlock buffered = bufferedResults.remove(targetRowId);
            if (buffered != null) {
                emitBufferedBlock(buffered, fallbackKind, timestamp);
                return true;
            }
        }
        if (fifoFrames == 0) {
            return false;
        }
        final int n = responseFifos.length;
        for (int k = 0; k < n; k++) {
            int f = lastMatchedFifo + k;
            if (f >= n) {
                f -= n;
            }
            final ResponseFifo fifo = responseFifos[f];
            ResponseChunk head = fifo.chunks.peekFirst();
            while (head != null) {
                final long headRowId = head.rowIds[head.next];
                if (headRowId > targetRowId) {
                    break;
                }
                final int frame = head.next;
                if (++head.next == head.count) {
                    fifo.chunks.pollFirst();
                }
                fifoFrames--;
                if (headRowId == targetRowId) {
                    lastMatchedFifo = f;
                    if (!bufferedResults.isEmpty()) {
                        bufferedResults.remove(targetRowId); // a replayed copy
                    }
                    if (head.decoded) {
                        emitDecodedFrame(head, frame, fallbackKind, timestamp);
                    } else {
                        emitFrame(head.data, head.offsets[frame], fallbackKind, timestamp);
                    }
                    return true;
                }
                head = fifo.chunks.peekFirst();
            }
        }
        return false;
    }

    /** Puts a reader thread's frames into its runtime's FIFO (or bufferedResults) and records them for the ACK. */
    private void acceptChunk(ResponseChunk chunk) throws IOException {
        final ResponseFifo fifo = responseFifos[chunk.endpointIndex];
        boolean ordered = chunk.rowIds[0] > fifo.lastRowId;
        for (int i = 1; ordered && i < chunk.count; i++) {
            ordered = chunk.rowIds[i] > chunk.rowIds[i - 1];
        }
        if (ordered) {
            fifo.chunks.addLast(chunk);
            fifo.lastRowId = chunk.rowIds[chunk.count - 1];
            fifoFrames += chunk.count;
            // ACK the contiguous runs of the chunk (usually one run: a batch of consecutive rows)
            int runStart = 0;
            for (int i = 1; i <= chunk.count; i++) {
                if (i == chunk.count || chunk.rowIds[i] != chunk.rowIds[i - 1] + 1) {
                    recordReceivedRange(chunk.rowIds[runStart], chunk.rowIds[i - 1]);
                    runStart = i;
                }
            }
        } else {
            for (int i = 0; i < chunk.count; i++) {
                bufferOrAckResult(new ResponseBlock(chunk.rowIds[i], chunk.copyFrame(i), chunk.endpointIndex));
            }
        }
        flushPendingAcks(false);
        if (bufferedResults.size() + fifoFrames > tcpConfig.getReorderMaxBuffer() + CHUNK_MAX_FRAMES * responseFifos.length) {
            throw new IOException(
                    "ExternalRuntimePostOperator dynamic reorder buffer exceeded "
                            + tcpConfig.getReorderMaxBuffer()
                            + " entries; increase reorderMax or reduce retry lag.");
        }
    }

    private void emitDecodedFrame(ResponseChunk chunk, int frame, RowKind fallbackKind, long timestamp) {
        final int first = chunk.frameFirstRow[frame];
        final int end = frame + 1 < chunk.count ? chunk.frameFirstRow[frame + 1] : chunk.rowCount;
        if (first == end) {
            return;
        }
        final org.apache.flink.core.memory.MemorySegment segment = chunk.rowSegment();
        for (int r = first; r < end; r++) {
            decodedRow.pointTo(segment, chunk.rowOffsets[r], chunk.rowSizes[r]);
            decodedRow.setRowKind(ExternalRuntimeBinaryCodec.opToRowKind(chunk.rowOps[r], fallbackKind));
            reuseStreamRecord.replace(decodedRow, timestamp);
            output.collect(reuseStreamRecord);
        }
    }

    private void emitFrame(byte[] buffer, int offset, RowKind fallbackKind, long timestamp) throws IOException {
        int pos = offset + 4 + 8; // __op, __rowId
        if ((buffer[pos] & 1) != 0) {
            throw new IOException("ExternalRuntimePostOperator received null count");
        }
        pos += 1;
        final int count = readIntBE(buffer, pos);
        pos += 4;
        if (count < 0) {
            throw new IOException("ExternalRuntimePostOperator received negative count: " + count);
        }
        final GenericRowData rowToEmit = reuseObjects ? reuseRow : null;
        for (int i = 0; i < count; i++) {
            pos = decodeAndEmitRow(buffer, pos, fallbackKind, rowToEmit, reuseStreamRecord, timestamp);
        }
    }

    private void drainAsyncQueueIntoBufferedResults() throws IOException {
        if (asyncResponseQueue == null || bufferedResults == null) {
            return;
        }

        int drained = 0;
        while (drained < 1024) {
            final ResponseChunk chunk = asyncResponseQueue.poll();
            if (chunk == null) {
                break;
            }
            acceptChunk(chunk);
            drained++;
        }
    }

    private void bufferOrAckResult(ResponseBlock block) throws IOException {
        if (block.rowId < expectedRowId) {
            recordReceivedResult(block.rowId);
            return;
        }
        final ResponseBlock previous = bufferedResults.putIfAbsent(block.rowId, block);
        if (previous != null) {
            recordReceivedResult(block.rowId);
            return;
        }
        recordReceivedResult(block.rowId);
        if (bufferedResults.size() > tcpConfig.getReorderMaxBuffer()) {
            throw new IOException(
                    "ExternalRuntimePostOperator dynamic reorder buffer exceeded "
                            + tcpConfig.getReorderMaxBuffer()
                            + " entries; increase reorderMax or reduce retry lag.");
        }
    }

    private void recordReceivedRange(long firstRowId, long lastRowId) throws IOException {
        if (ackTracker == null || firstRowId < 0L) {
            return;
        }
        try {
            ackTracker.markReceivedRange(firstRowId, lastRowId, System.nanoTime());
        } catch (IllegalStateException e) {
            throw new IOException("ExternalRuntimePostOperator cumulative ACK tracking failed.", e);
        }
    }

    private void recordReceivedResult(long rowId) throws IOException {
        if (ackTracker == null || rowId < 0L) {
            return;
        }
        try {
            ackTracker.markReceived(rowId, System.nanoTime());
        } catch (IllegalStateException e) {
            throw new IOException("ExternalRuntimePostOperator cumulative ACK tracking failed.", e);
        }
        flushPendingAcks(false);
    }

    private void writeAck(OutputStream out, long rowId) throws IOException {
        writeIntBE(out, ACK_FRAME_LEN);
        writeIntBE(out, ACK_OP);
        writeLongBE(out, rowId);
    }

    private void flushPendingAcks(boolean force) {
        if (ackTracker == null) {
            return;
        }
        final long ackRowId = ackTracker.pollReadyAck(System.nanoTime(), force);
        if (ackRowId < 0L) {
            return;
        }
        broadcastAck(ackRowId);
    }

    private void broadcastAck(long rowId) {
        if (ackQueues == null || rowId < 0L) {
            return;
        }
        for (int endpointIndex = 0; endpointIndex < ackQueues.size(); endpointIndex++) {
            enqueueAck(endpointIndex, rowId);
        }
    }

    private boolean hasDisconnectedEndpoint() {
        if (sockets == null || sockets.isEmpty()) {
            return true;
        }
        for (int i = 0; i < sockets.size(); i++) {
            if (!isEndpointConnected(i)) {
                return true;
            }
        }
        return false;
    }

    private void startResponseReaderThreads() {
        for (int i = 0; i < endpoints.size(); i++) {
            final int endpointIndex = i;
            final Thread reader =
                    new Thread(
                            () -> runResponseReader(endpointIndex),
                            "external-runtime-post-read-" + endpointIndex);
            reader.setDaemon(true);
            responseReaderThreads.add(reader);
            reader.start();
        }
    }

    private void startAckWriterThreads() {
        if (ackQueues == null || ackWriterThreads == null) {
            return;
        }
        for (int i = 0; i < endpoints.size(); i++) {
            final int endpointIndex = i;
            final Thread writer =
                    new Thread(
                            () -> runAckWriter(endpointIndex, ackQueues.get(endpointIndex)),
                            "external-runtime-post-ack-" + endpointIndex);
            writer.setDaemon(true);
            ackWriterThreads.add(writer);
            writer.start();
        }
    }

    private void startAckBroadcastThread() {
        if (!ackBroadcastRunning) {
            return;
        }
        ackBroadcastThread = new Thread(this::runAckBroadcastLoop, "external-runtime-post-ack-broadcast");
        ackBroadcastThread.setDaemon(true);
        ackBroadcastThread.start();
    }

    private void runAckBroadcastLoop() {
        while (ackBroadcastRunning) {
            flushPendingAcks(false);
            try {
                TimeUnit.NANOSECONDS.sleep(ACK_BROADCAST_POLL_SLEEP_NANOS);
            } catch (InterruptedException e) {
                if (!ackBroadcastRunning) {
                    return;
                }
            }
        }
    }

    /** Decodes the rows of the chunk's last frame into binary rows stored in the chunk. */
    private void decodeFrameIntoChunk(
            ResponseChunk chunk,
            int offset,
            org.apache.flink.table.data.binary.BinaryRowData row,
            org.apache.flink.table.data.writer.BinaryRowWriter writer)
            throws IOException {
        int pos = offset + 4 + 8; // __op, __rowId
        if ((chunk.data[pos] & 1) != 0) {
            throw new IOException("ExternalRuntimePostOperator received null count");
        }
        pos += 1;
        final int count = readIntBE(chunk.data, pos);
        pos += 4;
        if (count < 0) {
            throw new IOException("ExternalRuntimePostOperator received negative count: " + count);
        }
        chunk.beginDecodedFrame();
        for (int i = 0; i < count; i++) {
            final int op = readIntBE(chunk.data, pos);
            pos += 4 + 8; // __op, __rowId
            pos = ExternalRuntimeBinaryCodec.decodeFieldsIntoBinary(
                    chunk.data, pos, resultWireTypes, resultTargetTypes, writer);
            chunk.addDecodedRow(op, row);
        }
    }

    private void offerChunk(ResponseChunk chunk) throws InterruptedException {
        while (responseReadersRunning) {
            if (asyncResponseQueue.offer(chunk, 10L, TimeUnit.MILLISECONDS)) {
                return;
            }
        }
    }

    private void runResponseReader(int endpointIndex) {
        ResponseChunk chunk = null;
        // Reader threads decode the responses into binary rows (one per runtime, in parallel); the POST
        // thread only emits them.
        final org.apache.flink.table.data.binary.BinaryRowData readerRow =
                binaryDecode ? new org.apache.flink.table.data.binary.BinaryRowData(resultTargetTypes.length) : null;
        final org.apache.flink.table.data.writer.BinaryRowWriter readerWriter =
                binaryDecode ? new org.apache.flink.table.data.writer.BinaryRowWriter(readerRow) : null;
        while (responseReadersRunning) {
            try {
                if (!isEndpointConnected(endpointIndex)) {
                    maybeReconnectOneEndpoint(endpointIndex);
                    TimeUnit.MILLISECONDS.sleep(2L);
                    continue;
                }
                final BufferedInputStream in = ins.get(endpointIndex);
                if (in == null) {
                    TimeUnit.MILLISECONDS.sleep(2L);
                    continue;
                }
                // Read every frame that is already here into one chunk: one queue hand-over per
                // chunk instead of per row.
                do {
                    final int batchLen = readIntBE(in);
                    if (batchLen <= 0 || batchLen > MAX_FRAME_BYTES) {
                        throw new IOException(
                                "ExternalRuntimePostOperator received invalid frame size: " + batchLen);
                    }
                    if (chunk == null) {
                        chunk = new ResponseChunk(endpointIndex, Math.max(CHUNK_MAX_BYTES, batchLen));
                    }
                    final int offset = chunk.reserve(batchLen);
                    readFully(in, chunk.data, offset, batchLen);
                    if (statefulPost != null && batchLen >= 4 && chunk.data[offset] < 0) {
                        final byte[] control = java.util.Arrays.copyOfRange(chunk.data, offset, offset + batchLen);
                        chunk.unreserve(batchLen);
                        statefulPost.onControlFrame(endpointIndex, control, this::writeControlFrame);
                        continue;
                    }
                    if (batchLen < 12) {
                        throw new IOException("ExternalRuntimePostOperator received truncated frame");
                    }
                    chunk.add(offset, batchLen, readLongBE(chunk.data, offset + 4));
                    if (readerWriter != null) {
                        decodeFrameIntoChunk(chunk, offset, readerRow, readerWriter);
                    }
                } while (chunk.count < CHUNK_MAX_FRAMES && chunk.used < CHUNK_MAX_BYTES && in.available() >= 4);
                if (chunk.count > 0) {
                    offerChunk(chunk);
                }
                chunk = null;
            } catch (IOException io) {
                // frames read before the failure are complete: hand them over
                if (chunk != null && chunk.count > 0) {
                    try {
                        offerChunk(chunk);
                    } catch (InterruptedException ie) {
                        if (!responseReadersRunning) {
                            return;
                        }
                    }
                }
                chunk = null;
                if (!responseReadersRunning) {
                    return;
                }
                if (io instanceof SocketTimeoutException) {
                    continue;
                }
                markEndpointDisconnected(endpointIndex, io);
                if (!dynamicRoutingEnabled && asyncReadFailure != null) {
                    asyncReadFailure.compareAndSet(null, io);
                }
            } catch (InterruptedException ie) {
                if (!responseReadersRunning) {
                    return;
                }
            }
        }
    }

    private void enqueueAck(int endpointIndex, long rowId) {
        if (ackQueues == null || endpointIndex < 0 || endpointIndex >= ackQueues.size()) {
            return;
        }
        final ArrayBlockingQueue<Long> ackQueue = ackQueues.get(endpointIndex);
        if (ackQueue == null) {
            return;
        }
        while (ackWritersRunning) {
            if (ackQueue.offer(rowId)) {
                return;
            }
            ackQueue.poll();
        }
    }

    private void runAckWriter(int endpointIndex, ArrayBlockingQueue<Long> ackQueue) {
        final ByteArrayOutputStream ackBuffer = new ByteArrayOutputStream(ACK_FRAME_LEN);
        byte[] pendingAckBytes = null;
        long pendingAckRowId = -1L;
        while (ackWritersRunning || (ackQueue != null && !ackQueue.isEmpty())) {
            try {
                if (!isEndpointConnected(endpointIndex)) {
                    TimeUnit.MILLISECONDS.sleep(2L);
                    continue;
                }
                final BufferedOutputStream out =
                        outs == null || endpointIndex >= outs.size() ? null : outs.get(endpointIndex);
                if (out == null) {
                    TimeUnit.MILLISECONDS.sleep(2L);
                    continue;
                }
                if (pendingAckBytes == null) {
                    final Long firstRowId = ackQueue.poll(50L, TimeUnit.MILLISECONDS);
                    if (firstRowId == null) {
                        continue;
                    }
                    long latestAckRowId = firstRowId;
                    ackBuffer.reset();
                    final long flushDeadline = System.nanoTime() + ACK_FLUSH_LINGER_MS * 1_000_000L;
                    while (true) {
                        final Long nextRowId = ackQueue.poll();
                        if (nextRowId == null) {
                            if (System.nanoTime() >= flushDeadline) {
                                break;
                            }
                            TimeUnit.MICROSECONDS.sleep(100L);
                            continue;
                        }
                        if (nextRowId > latestAckRowId) {
                            latestAckRowId = nextRowId;
                        }
                    }
                    writeAck(ackBuffer, latestAckRowId);
                    pendingAckBytes = ackBuffer.toByteArray();
                    pendingAckRowId = latestAckRowId;
                }
                synchronized (out) {
                    out.write(pendingAckBytes);
                    out.flush();
                }
                pendingAckBytes = null;
                pendingAckRowId = -1L;
            } catch (InterruptedException e) {
                if (!ackWritersRunning) {
                    return;
                }
            } catch (IOException e) {
                markEndpointDisconnected(endpointIndex, e);
                if (LOG.isDebugEnabled()) {
                    LOG.debug(
                            "ExternalRuntimePostOperator ACK writer failed for endpoint {}; retrying cumulative ACK {} after reconnect.",
                            endpointIndex,
                            pendingAckRowId,
                            e);
                }
                try {
                    TimeUnit.MILLISECONDS.sleep(2L);
                } catch (InterruptedException ie) {
                    if (!ackWritersRunning) {
                        return;
                    }
                }
            }
        }
    }

    /** Writes a control frame (RESTORE) to a runtime; shares the connection with the ACK writer. */
    private void writeControlFrame(int endpointIndex, byte[] frame) throws IOException {
        final BufferedOutputStream out =
                outs == null || endpointIndex >= outs.size() ? null : outs.get(endpointIndex);
        if (out == null) {
            throw new IOException("runtime endpoint " + endpointIndex + " is not connected");
        }
        synchronized (out) {
            out.write(frame);
            out.flush();
        }
    }

    private long missingBatchNoProgressTimeoutNanos() {
        final long timeoutMs =
                Math.max(
                        MISSING_BATCH_NO_PROGRESS_TIMEOUT_MS,
                        Math.max(
                                (long) DYNAMIC_MISSING_ROW_TIMEOUT_MS,
                                (long) tcpConfig.getFailoverReconnectBackoffMs() * 4L));
        return timeoutMs * 1_000_000L;
    }

    private long parseBlockRowId(byte[] payload) throws IOException {
        if (payload.length < 12) {
            throw new IOException("ExternalRuntimePostOperator received truncated frame");
        }
        return readLongBE(payload, 4);
    }

    private void maybeReconnectOneEndpoint(int endpointIndex) {
        final long now = System.nanoTime();
        if (endpointReconnectAtNanos[endpointIndex] > now) {
            return;
        }
        try {
            connectEndpoint(endpointIndex);
        } catch (IOException e) {
            endpointReconnectAtNanos[endpointIndex] =
                    now + (long) tcpConfig.getFailoverReconnectBackoffMs() * 1_000_000L;
            if (!dynamicRoutingEnabled && asyncReadFailure != null) {
                asyncReadFailure.compareAndSet(null, e);
            }
        }
    }

    private void readNextDynamicBlockDirect(
            RowKind fallbackKind, long targetRowId, long timestamp)
            throws IOException {
        // Check buffer for previously read out-of-order blocks
        if (!dynamicBlockBuffer.isEmpty()) {
            final ResponseBlock buffered = dynamicBlockBuffer.remove(targetRowId);
            if (buffered != null) {
                emitBufferedBlock(buffered, fallbackKind, timestamp);
                observeMatchedTargetEndpoint(buffered.endpointIndex, targetRowId);
                maybeRefreshRoutingWidthHint(targetRowId);
                return;
            }
        }

        if (tryReadHintedEndpoint(fallbackKind, targetRowId, timestamp)) {
            return;
        }

        while (true) {
            final int endpointIndex = pollNextReadyEndpoint();
            if (endpointIndex < 0) {
                if (tryReadHintedEndpoint(fallbackKind, targetRowId, timestamp)) {
                    return;
                }
                continue;
            }
            try {
                final Long blockRowId = tryReadFrameIntoBufferFromChannel(endpointIndex);
                if (blockRowId == null) {
                    continue;
                }
                if (blockRowId == targetRowId) {
                    emitRowsFromBuffer(fallbackKind, timestamp);
                    observeMatchedTargetEndpoint(endpointIndex, targetRowId);
                    maybeRefreshRoutingWidthHint(targetRowId);
                    return;
                }
                bufferBlock(materializeBlockFromBuffer(blockRowId, endpointIndex), targetRowId);
            } catch (IOException io) {
                markEndpointDisconnected(endpointIndex, io);
            }
        }
    }

    private boolean tryReadHintedEndpoint(RowKind fallbackKind, long targetRowId, long timestamp)
            throws IOException {
        if (channels == null || channels.isEmpty()) {
            return false;
        }
        final int width = Math.max(1, Math.min(routingWidthHint, channels.size()));
        final int endpointIndex = Math.floorMod(targetRowId, width);
        if (!isEndpointConnected(endpointIndex)) {
            return false;
        }
        try {
            final Long blockRowId = tryReadFrameIntoBufferFromChannel(endpointIndex);
            if (blockRowId == null) {
                return false;
            }
            if (blockRowId == targetRowId) {
                emitRowsFromBuffer(fallbackKind, timestamp);
                observeMatchedTargetEndpoint(endpointIndex, targetRowId);
                maybeRefreshRoutingWidthHint(targetRowId);
                return true;
            }
            bufferBlock(materializeBlockFromBuffer(blockRowId, endpointIndex), targetRowId);
            return false;
        } catch (IOException io) {
            markEndpointDisconnected(endpointIndex, io);
            return false;
        }
    }

    private Long tryReadFrameIntoBufferFromChannel(int endpointIndex) throws IOException {
        final SocketChannel channel = channels.get(endpointIndex);
        if (channel == null) {
            throw new IOException(
                    "ExternalRuntimePostOperator endpoint "
                            + endpointIndex
                            + " channel not initialized");
        }
        final ChannelFrameState state = channelFrameStates.get(endpointIndex);

        if (!state.readingPayload) {
            while (state.lenBuf.hasRemaining()) {
                final int lenRead = channel.read(state.lenBuf);
                if (lenRead < 0) {
                    throw new IOException("EOF while reading dynamic frame length");
                }
                if (lenRead == 0) {
                    return null;
                }
            }
            state.lenBuf.flip();
            final int batchLen = state.lenBuf.getInt();
            state.lenBuf.clear();
            if (batchLen <= 0 || batchLen > MAX_FRAME_BYTES) {
                throw new IOException(
                        "ExternalRuntimePostOperator received invalid frame size: " + batchLen);
            }
            state.ensurePayloadCapacity(batchLen);
            state.payloadBuf.clear();
            state.payloadBuf.limit(batchLen);
            state.readingPayload = true;
        }

        while (state.payloadBuf.hasRemaining()) {
            final int payloadRead = channel.read(state.payloadBuf);
            if (payloadRead < 0) {
                throw new IOException("EOF while reading dynamic frame payload");
            }
            if (payloadRead == 0) {
                return null;
            }
        }

        state.payloadBuf.flip();
        final int batchLen = state.payloadBuf.remaining();
        lastFrameLen = batchLen;

        // decode directly from payloadBuf's backing array (heap buffer, see ChannelFrameState),
        // no per-block copy
        frameBuf = state.payloadBuf.array();

        state.readingPayload = false;

        return parseFrameHeaderFromFrameBuf();
    }

    /**
     * Emits rows directly from frameBuf without allocating ResponseBlock/ArrayList.
     */
    private void emitRowsFromBuffer(RowKind fallbackKind, long timestamp) throws IOException {
        int pos = frameDataPos;
        final int count = frameDataCount;
        final GenericRowData rowToEmit = reuseObjects ? reuseRow : null;
        for (int i = 0; i < count; i++) {
            pos = decodeAndEmitRow(
                    frameBuf, pos, fallbackKind, rowToEmit, reuseStreamRecord, timestamp);
        }
    }

    /**
     * Copies the current frame for out-of-order buffering without decoding rows
     * eagerly.
     */
    private ResponseBlock materializeBlockFromBuffer(long blockRowId, int endpointIndex) {
        final byte[] payload = new byte[lastFrameLen];
        System.arraycopy(frameBuf, 0, payload, 0, lastFrameLen);
        return new ResponseBlock(blockRowId, payload, endpointIndex);
    }

    private void emitBufferedBlock(ResponseBlock block, RowKind fallbackKind, long timestamp)
            throws IOException {
        ensureFrameBuf(block.payload.length);
        System.arraycopy(block.payload, 0, frameBuf, 0, block.payload.length);
        lastFrameLen = block.payload.length;
        final long blockRowId = parseFrameHeaderFromFrameBuf();
        if (blockRowId != block.rowId) {
            throw new IOException(
                    "ExternalRuntimePostOperator buffered block rowId mismatch: expected "
                            + block.rowId
                            + " but parsed "
                            + blockRowId);
        }
        emitRowsFromBuffer(fallbackKind, timestamp);
    }

    private void observeMatchedTargetEndpoint(int endpointIndex, long targetRowId) {
        if (lastMatchedTargetRowIdByEndpoint == null
                || endpointIndex < 0
                || endpointIndex >= lastMatchedTargetRowIdByEndpoint.length) {
            return;
        }
        lastMatchedTargetRowIdByEndpoint[endpointIndex] = targetRowId;
    }

    private void maybeRefreshRoutingWidthHint(long targetRowId) {
        if (lastMatchedTargetRowIdByEndpoint == null || lastMatchedTargetRowIdByEndpoint.length == 0) {
            return;
        }
        final long cutoff = targetRowId - ROUTING_HINT_RECENCY_ROWS;
        int widest = 1;
        for (int i = lastMatchedTargetRowIdByEndpoint.length - 1; i >= 0; i--) {
            if (lastMatchedTargetRowIdByEndpoint[i] >= cutoff) {
                widest = i + 1;
                break;
            }
        }
        routingWidthHint = Math.max(1, widest);
    }

    /** Polls selector for one readable endpoint, returns index or -1 on timeout. */
    private int pollNextReadyEndpoint() throws IOException {
        maybeReconnectEndpoints();
        updateConnectedEndpointCount();

        if (cachedConnectedCount <= 0) {
            maybeReconnectEndpoints();
            if (cachedConnectedCount <= 0) {
                throw new IOException(
                        "ExternalRuntimePostOperator has no connected runtime endpoints.");
            }
        }

        if (selector == null) {
            return -1;
        }

        if (readyEndpointQueue != null) {
            while (!readyEndpointQueue.isEmpty()) {
                final int endpointIndex = readyEndpointQueue.pollFirst();
                if (readyEndpointQueued != null && endpointIndex >= 0 && endpointIndex < readyEndpointQueued.length) {
                    readyEndpointQueued[endpointIndex] = false;
                }
                if (isEndpointConnected(endpointIndex)) {
                    return endpointIndex;
                }
            }
        }

        // First do a non-blocking poll; in steady state this avoids a blocking select()
        // call per row.
        int ready = selector.selectNow();
        if (ready <= 0) {
            // Fall back to a blocking select with the configured timeout.
            ready = selector.select(tcpConfig.getFailoverPollTimeoutMs());
        }
        if (ready <= 0) {
            maybeReconnectEndpoints();
            return -1;
        }

        final Iterator<SelectionKey> it = selector.selectedKeys().iterator();
        while (it.hasNext()) {
            final SelectionKey key = it.next();
            it.remove();
            if (!key.isValid() || !key.isReadable()) {
                continue;
            }
            final int endpointIndex = (Integer) key.attachment();
            if (isEndpointConnected(endpointIndex)) {
                if (readyEndpointQueued == null
                        || endpointIndex < 0
                        || endpointIndex >= readyEndpointQueued.length
                        || !readyEndpointQueued[endpointIndex]) {
                    readyEndpointQueue.addLast(endpointIndex);
                    if (readyEndpointQueued != null
                            && endpointIndex >= 0
                            && endpointIndex < readyEndpointQueued.length) {
                        readyEndpointQueued[endpointIndex] = true;
                    }
                }
            }
        }
        while (readyEndpointQueue != null && !readyEndpointQueue.isEmpty()) {
            final int endpointIndex = readyEndpointQueue.pollFirst();
            if (readyEndpointQueued != null && endpointIndex >= 0 && endpointIndex < readyEndpointQueued.length) {
                readyEndpointQueued[endpointIndex] = false;
            }
            if (isEndpointConnected(endpointIndex)) {
                return endpointIndex;
            }
        }
        maybeReconnectEndpoints();
        return -1;
    }

    private void bufferBlock(ResponseBlock block, long targetRowId) throws IOException {
        if (block.rowId < targetRowId) {
            LOG.debug(
                    "ExternalRuntimePostOperator dropping stale dynamic block rowId={} (targetRowId={}).",
                    block.rowId,
                    targetRowId);
            return;
        }
        dynamicBlockBuffer.put(block.rowId, block);
        if (dynamicBlockBuffer.size() > tcpConfig.getReorderMaxBuffer()) {
            throw new IOException(
                    "ExternalRuntimePostOperator dynamic reorder buffer exceeded "
                            + tcpConfig.getReorderMaxBuffer()
                            + " entries; increase reorderMax or reduce failover lag.");
        }
    }

    private long parseFrameHeaderFromFrameBuf() throws IOException {
        int pos = 0;
        pos += 4; // __op
        final long blockRowId = readLongBE(frameBuf, pos);
        pos += 8;

        final boolean countIsNull = (frameBuf[pos] & 1) != 0;
        pos += 1;
        if (countIsNull) {
            throw new IOException("ExternalRuntimePostOperator received null count");
        }

        final int count = readIntBE(frameBuf, pos);
        pos += 4;
        if (count < 0) {
            throw new IOException("ExternalRuntimePostOperator received negative count: " + count);
        }

        this.frameDataPos = pos;
        this.frameDataCount = count;
        return blockRowId;
    }

    private void updateConnectedEndpointCount() {
        int count = 0;
        for (int i = 0; i < endpoints.size(); i++) {
            if (isEndpointConnected(i)) {
                count++;
            }
        }
        cachedConnectedCount = count;
    }

    private int connectedEndpointCount() {
        if (sockets == null) {
            return 0;
        }
        int connected = 0;
        for (int i = 0; i < sockets.size(); i++) {
            if (isEndpointConnected(i)) {
                connected++;
            }
        }
        return connected;
    }

    private boolean isEndpointConnected(int endpointIndex) {
        if (endpointIndex < 0 || endpointIndex >= sockets.size()) {
            return false;
        }
        if (dynamicRoutingEnabled) {
            if (threadedReadEnabled) {
                return sockets.get(endpointIndex) != null
                        && ins.get(endpointIndex) != null
                        && outs.get(endpointIndex) != null;
            }
            return sockets.get(endpointIndex) != null
                    && outs.get(endpointIndex) != null
                    && channels.get(endpointIndex) != null;
        }
        return endpointIndex >= 0
                && endpointIndex < sockets.size()
                && sockets.get(endpointIndex) != null
                && ins.get(endpointIndex) != null
                && outs.get(endpointIndex) != null;
    }

    private void maybeReconnectEndpoints() {
        if (!dynamicRoutingEnabled || threadedReadEnabled) {
            return;
        }
        final long now = System.nanoTime();
        for (int i = 0; i < endpoints.size(); i++) {
            if (isEndpointConnected(i) || endpointReconnectAtNanos[i] > now) {
                continue;
            }
            try {
                connectEndpoint(i);
            } catch (IOException e) {
                endpointReconnectAtNanos[i] = now + (long) tcpConfig.getFailoverReconnectBackoffMs() * 1_000_000L;
                LOG.debug(
                        "ExternalRuntimePostOperator reconnect attempt failed for endpoint {}:{}",
                        endpoints.get(i).getHost(),
                        endpoints.get(i).getReceivePort(),
                        e);
            }
        }
    }

    private void connectEndpoint(int endpointIndex) throws IOException {
        final ExternalRuntimeTcpConfig.ExternalRuntimeEndpoint endpoint = endpoints.get(endpointIndex);

        if (dynamicRoutingEnabled && !threadedReadEnabled) {
            SocketChannel candidateChannel = null;
            Socket candidateSocket = null;
            BufferedOutputStream candidateOut = null;
            try {
                candidateChannel = SocketChannel.open();
                candidateChannel.configureBlocking(true);
                candidateSocket = candidateChannel.socket();
                candidateSocket.setTcpNoDelay(true);
                candidateSocket.connect(
                        new InetSocketAddress(endpoint.getHost(), endpoint.getReceivePort()),
                        tcpConfig.getConnectTimeoutMs());

                candidateOut = new BufferedOutputStream(
                        candidateSocket.getOutputStream(), tcpConfig.getBufferSize());
                writeLengthPrefixedJson(candidateOut, configJson);
                candidateOut.flush();

                candidateChannel.configureBlocking(false);
                selector.wakeup();
                candidateChannel.register(selector, SelectionKey.OP_READ, endpointIndex);

                closeQuietly(channels.get(endpointIndex));
                closeQuietly(outs.get(endpointIndex));
                closeQuietly(sockets.get(endpointIndex));

                channels.set(endpointIndex, candidateChannel);
                ins.set(endpointIndex, null);
                outs.set(endpointIndex, candidateOut);
                sockets.set(endpointIndex, candidateSocket);
                endpointReconnectAtNanos[endpointIndex] = 0L;
                refreshPrimarySocket();
                updateConnectedEndpointCount();
                return;
            } catch (IOException e) {
                closeQuietly(candidateOut);
                closeQuietly(candidateSocket);
                closeQuietly(candidateChannel);
                throw e;
            }
        }

        Socket candidateSocket = null;
        BufferedInputStream candidateIn = null;
        BufferedOutputStream candidateOut = null;
        try {
            candidateSocket = connectSocket(
                    endpoint.getHost(),
                    endpoint.getReceivePort(),
                    tcpConfig.getConnectTimeoutMs());

            final int readTimeoutMs = tcpConfig.getReadTimeoutMs() > 0
                    ? tcpConfig.getReadTimeoutMs()
                    : 0;
            if (readTimeoutMs > 0) {
                candidateSocket.setSoTimeout(readTimeoutMs);
            }

            candidateIn = new BufferedInputStream(candidateSocket.getInputStream(), tcpConfig.getBufferSize());
            candidateOut = new BufferedOutputStream(candidateSocket.getOutputStream(), tcpConfig.getBufferSize());
            writeLengthPrefixedJson(candidateOut, configJson);
            candidateOut.flush();

            closeQuietly(ins.get(endpointIndex));
            closeQuietly(outs.get(endpointIndex));
            closeQuietly(sockets.get(endpointIndex));

            ins.set(endpointIndex, candidateIn);
            outs.set(endpointIndex, candidateOut);
            sockets.set(endpointIndex, candidateSocket);
            endpointReconnectAtNanos[endpointIndex] = 0L;
            refreshPrimarySocket();
            updateConnectedEndpointCount();
        } catch (IOException e) {
            closeQuietly(candidateIn);
            closeQuietly(candidateOut);
            closeQuietly(candidateSocket);
            throw e;
        }
    }

    private void markEndpointDisconnected(int endpointIndex, IOException cause) {
        final ExternalRuntimeTcpConfig.ExternalRuntimeEndpoint endpoint = endpoints.get(endpointIndex);
        if (dynamicRoutingEnabled) {
            if (!threadedReadEnabled) {
                closeQuietly(channels.get(endpointIndex));
                channels.set(endpointIndex, null);
                final ChannelFrameState frameState = channelFrameStates.get(endpointIndex);
                frameState.lenBuf.clear();
                frameState.readingPayload = false;
                if (frameState.payloadBuf != null) {
                    frameState.payloadBuf.clear();
                }
                if (readyEndpointQueue != null) {
                    readyEndpointQueue.removeIf(idx -> idx == endpointIndex);
                }
                if (readyEndpointQueued != null
                        && endpointIndex >= 0
                        && endpointIndex < readyEndpointQueued.length) {
                    readyEndpointQueued[endpointIndex] = false;
                }
            }
        }
        closeQuietly(ins.get(endpointIndex));
        closeQuietly(outs.get(endpointIndex));
        closeQuietly(sockets.get(endpointIndex));
        ins.set(endpointIndex, null);
        outs.set(endpointIndex, null);
        sockets.set(endpointIndex, null);
        endpointReconnectAtNanos[endpointIndex] = System.nanoTime()
                + (long) tcpConfig.getFailoverReconnectBackoffMs() * 1_000_000L;
        refreshPrimarySocket();
        updateConnectedEndpointCount();
        if (isExpectedDisconnect(cause)) {
            LOG.info(
                    "ExternalRuntimePostOperator disconnected endpoint {}:{} ({}); will retry.",
                    endpoint.getHost(),
                    endpoint.getReceivePort(),
                    summarizeDisconnect(cause));
            if (LOG.isDebugEnabled()) {
                LOG.debug(
                        "ExternalRuntimePostOperator expected disconnect details for endpoint {}:{}.",
                        endpoint.getHost(),
                        endpoint.getReceivePort(),
                        cause);
            }
            return;
        }
        LOG.warn(
                "ExternalRuntimePostOperator disconnected endpoint {}:{}; will retry.",
                endpoint.getHost(),
                endpoint.getReceivePort(),
                cause);
    }

    private boolean isExpectedDisconnect(IOException cause) {
        if (cause == null) {
            return false;
        }
        if (cause instanceof EOFException) {
            return true;
        }
        final String msg = cause.getMessage();
        if (msg == null || msg.isEmpty()) {
            return false;
        }
        return msg.contains("Connection reset") || msg.contains("Broken pipe");
    }

    private String summarizeDisconnect(IOException cause) {
        if (cause == null) {
            return "unknown";
        }
        final String message = cause.getMessage();
        if (message == null || message.isEmpty()) {
            return cause.getClass().getSimpleName();
        }
        return message;
    }

    private void refreshPrimarySocket() {
        socket = null;
        if (sockets == null) {
            return;
        }
        for (Socket candidate : sockets) {
            if (candidate != null) {
                socket = candidate;
                return;
            }
        }
    }

    private void readAndEmitBlock(
            int endpointIndex,
            RowKind fallbackKind,
            long targetRowId,
            long timestamp)
            throws IOException {
        final BufferedInputStream in = ins.get(endpointIndex);

        final int batchLen = readIntBE(in);
        ensureFrameBuf(batchLen);
        readFully(in, frameBuf, 0, batchLen);

        int pos = 0;

        pos += 4; // __op
        final long blockRowId = readLongBE(frameBuf, pos);
        pos += 8;

        if (blockRowId != targetRowId) {
            throw new IOException(
                    "ExternalRuntimePostOperator expected rowId "
                            + targetRowId
                            + " but received "
                            + blockRowId);
        }

        final boolean countIsNull = (frameBuf[pos] & 1) != 0;
        pos += 1;

        if (countIsNull) {
            throw new IOException("ExternalRuntimePostOperator received null count");
        }

        final int count = readIntBE(frameBuf, pos);
        pos += 4;

        if (count < 0) {
            throw new IOException("ExternalRuntimePostOperator received negative count: " + count);
        }
        if (count == 0) {
            return;
        }

        final GenericRowData rowToEmit = reuseObjects ? reuseRow : null;

        if (reuseObjects && reuseStreamRecord != null) {
            for (int i = 0; i < count; i++) {
                pos = decodeAndEmitRow(frameBuf, pos, fallbackKind, rowToEmit, reuseStreamRecord, timestamp);
            }
        } else {
            for (int i = 0; i < count; i++) {
                pos = decodeAndEmitRow(
                        frameBuf, pos, fallbackKind, rowToEmit, reuseStreamRecord, timestamp);
            }
        }
    }

    private int decodeAndEmitRow(
            byte[] buffer,
            int pos,
            RowKind fallbackKind,
            GenericRowData reuseRow,
            StreamRecord<RowData> reuseRecord,
            long timestamp)
            throws IOException {

        final int op = readIntBE(buffer, pos);
        pos += 4;
        pos += 8; // skip __rowId

        if (binaryDecode) {
            pos = ExternalRuntimeBinaryCodec.decodeFieldsIntoBinary(
                    buffer, pos, resultWireTypes, resultTargetTypes, binaryWriter);
            binaryRow.setRowKind(ExternalRuntimeBinaryCodec.opToRowKind(op, fallbackKind));
            if (reuseRecord != null) {
                reuseRecord.replace(binaryRow, timestamp);
                output.collect(reuseRecord);
            } else {
                output.collect(new StreamRecord<>(binaryRow, timestamp));
            }
            return pos;
        }

        final int nFields = resultFieldTypes.size();
        final int nullBytes = (nFields + 7) >>> 3;
        final int nullBitmapPos = pos;
        pos += nullBytes;

        final GenericRowData outRow = reuseRow != null && reuseRow.getArity() == nFields
                ? reuseRow
                : new GenericRowData(nFields);

        for (int i = 0; i < nFields; i++) {
            if (isNullBitSet(buffer, nullBitmapPos, i)) {
                outRow.setField(i, null);
                continue;
            }

            final WireType wt = resultWireTypes[i];
            pos = decodeFieldValueAndAdvance(buffer, pos, wt, resultReadTypes.get(i), resultFieldTypes.get(i), outRow,
                    i);
        }

        outRow.setRowKind(ExternalRuntimeBinaryCodec.opToRowKind(op, fallbackKind));

        if (reuseRecord != null) {
            reuseRecord.replace(outRow, timestamp);
            output.collect(reuseRecord);
        } else {
            output.collect(new StreamRecord<>(outRow, timestamp));
        }

        return pos;
    }

    private int decodeFieldValueAndAdvance(
            byte[] buf,
            int pos,
            WireType wt,
            LogicalType sourceType,
            LogicalType targetType,
            GenericRowData outRow,
            int fieldIndex)
            throws IOException {
        switch (wt) {
            case BOOL:
                outRow.setField(fieldIndex, buf[pos] != 0);
                return pos + 1;
            case INT32:
                outRow.setField(fieldIndex, readIntBE(buf, pos));
                return pos + 4;
            case INT64:
                outRow.setField(fieldIndex, readLongBE(buf, pos));
                return pos + 8;
            case TIMESTAMP_MILLIS: {
                final long millis = readLongBE(buf, pos);
                outRow.setField(fieldIndex, org.apache.flink.table.data.TimestampData.fromEpochMillis(millis));
                return pos + 8;
            }
            case FLOAT32:
                outRow.setField(fieldIndex, Float.intBitsToFloat(readIntBE(buf, pos)));
                return pos + 4;
            case FLOAT64:
                outRow.setField(fieldIndex, Double.longBitsToDouble(readLongBE(buf, pos)));
                return pos + 8;
            case STRING: {
                final int strLen = readIntBE(buf, pos);
                outRow.setField(fieldIndex, org.apache.flink.table.data.StringData.fromBytes(buf, pos + 4, strLen));
                return pos + 4 + strLen;
            }
            case BYTES: {
                final int bytesLen = readIntBE(buf, pos);
                byte[] bytes = new byte[bytesLen];
                System.arraycopy(buf, pos + 4, bytes, 0, bytesLen);
                outRow.setField(fieldIndex, bytes);
                return pos + 4 + bytesLen;
            }
            case DECIMAL_UNSCALED_I64: {
                final long unscaled = readLongBE(buf, pos);
                if (targetType instanceof org.apache.flink.table.types.logical.DecimalType) {
                    final org.apache.flink.table.types.logical.DecimalType dt = (org.apache.flink.table.types.logical.DecimalType) targetType;
                    outRow.setField(fieldIndex, org.apache.flink.table.data.DecimalData.fromUnscaledLong(
                            unscaled, dt.getPrecision(), dt.getScale()));
                } else {
                    outRow.setField(fieldIndex, unscaled);
                }
                return pos + 8;
            }
            case DECIMAL_UNSCALED_BYTES: {
                final int decLen = readIntBE(buf, pos);
                if (targetType instanceof org.apache.flink.table.types.logical.DecimalType) {
                    final org.apache.flink.table.types.logical.DecimalType dt = (org.apache.flink.table.types.logical.DecimalType) targetType;
                    outRow.setField(
                            fieldIndex,
                            ExternalRuntimeBinaryCodec.decimalFromTwosComplement(
                                    buf, pos + 4, decLen, dt.getPrecision(), dt.getScale()));
                } else {
                    final byte[] decBytes = new byte[decLen];
                    System.arraycopy(buf, pos + 4, decBytes, 0, decLen);
                    outRow.setField(fieldIndex, decBytes);
                }
                return pos + 4 + decLen;
            }
            default:
                throw new IOException("Unsupported wire type: " + wt);
        }
    }

    /**
     * Enables the binary decode path when object reuse is on and every result field has a type that
     * {@link ExternalRuntimeBinaryCodec#supportsBinaryDecode} can write directly; otherwise the
     * generic row path is used unchanged.
     */
    private void initBinaryDecode() {
        binaryDecode = false;
        binaryRow = null;
        binaryWriter = null;
        resultTargetTypes = null;
        if (!reuseObjects) {
            return; // a reused row is only safe when downstream may not retain emitted rows
        }
        final int n = resultFieldTypes.size();
        if (n == 0 || resultWireTypes.length != n) {
            return;
        }
        final LogicalType[] targets = resultFieldTypes.toArray(new LogicalType[0]);
        for (int i = 0; i < n; i++) {
            if (!ExternalRuntimeBinaryCodec.supportsBinaryDecode(resultWireTypes[i], targets[i])) {
                return;
            }
        }
        binaryRow = new org.apache.flink.table.data.binary.BinaryRowData(n);
        binaryWriter = new org.apache.flink.table.data.writer.BinaryRowWriter(binaryRow);
        resultTargetTypes = targets;
        binaryDecode = true;
        LOG.info("ExternalRuntimePostOperator decodes responses directly into binary rows ({} fields)", n);
    }

    private static boolean isNullBitSet(byte[] payload, int bitmapPos, int fieldIndex) {
        final int byteIndex = bitmapPos + (fieldIndex >>> 3);
        final int bit = fieldIndex & 7;
        return (payload[byteIndex] & (1 << bit)) != 0;
    }

    private static final class ResponseBlock {
        private final long rowId;
        private final byte[] payload;
        private final int endpointIndex;

        private ResponseBlock(long rowId, byte[] payload, int endpointIndex) {
            this.rowId = rowId;
            this.payload = payload;
            this.endpointIndex = endpointIndex;
        }
    }

    /** Consecutive response frames of one runtime, as read by its reader thread. */
    private static final class ResponseChunk {
        private final int endpointIndex;
        private byte[] data;
        private int used;
        private int[] offsets = new int[64];
        private long[] rowIds = new long[64];
        private int count;
        private int completeEnd; // end of the last complete frame
        private int next; // first frame not yet consumed (POST thread)
        // rows decoded by the reader thread (binaryDecode): frame i has rows frameFirstRow[i] ..
        private boolean decoded;
        private int[] frameFirstRow = new int[64];
        private byte[] rowData;
        private int rowUsed;
        private int[] rowOffsets;
        private int[] rowSizes;
        private int[] rowOps;
        private int rowCount;
        private org.apache.flink.core.memory.MemorySegment rowSegment;

        private ResponseChunk(int endpointIndex, int capacity) {
            this.endpointIndex = endpointIndex;
            this.data = new byte[capacity];
        }

        /** Room for a frame of len bytes; returns its offset. */
        private int reserve(int len) {
            if (used + len > data.length) {
                data = java.util.Arrays.copyOf(data, Math.max(data.length * 2, used + len));
            }
            final int offset = used;
            used += len;
            return offset;
        }

        private void unreserve(int len) {
            used -= len;
        }

        private void add(int offset, int len, long rowId) {
            if (count == offsets.length) {
                offsets = java.util.Arrays.copyOf(offsets, count * 2);
                rowIds = java.util.Arrays.copyOf(rowIds, count * 2);
            }
            offsets[count] = offset;
            rowIds[count] = rowId;
            count++;
            completeEnd = offset + len;
        }

        /** Called after add() for the frame just added, before its rows. */
        private void beginDecodedFrame() {
            if (!decoded) {
                decoded = true;
                rowData = new byte[Math.max(64 * 1024, data.length)];
                rowOffsets = new int[64];
                rowSizes = new int[64];
                rowOps = new int[64];
            }
            if (frameFirstRow.length < offsets.length) {
                frameFirstRow = java.util.Arrays.copyOf(frameFirstRow, offsets.length);
            }
            frameFirstRow[count - 1] = rowCount;
        }

        private void addDecodedRow(int op, org.apache.flink.table.data.binary.BinaryRowData row) {
            final int size = row.getSizeInBytes();
            if (rowUsed + size > rowData.length) {
                rowData = java.util.Arrays.copyOf(rowData, Math.max(rowData.length * 2, rowUsed + size));
            }
            if (rowCount == rowOffsets.length) {
                rowOffsets = java.util.Arrays.copyOf(rowOffsets, rowCount * 2);
                rowSizes = java.util.Arrays.copyOf(rowSizes, rowCount * 2);
                rowOps = java.util.Arrays.copyOf(rowOps, rowCount * 2);
            }
            org.apache.flink.table.data.binary.BinarySegmentUtils.copyToBytes(
                    row.getSegments(), row.getOffset(), rowData, rowUsed, size);
            rowOffsets[rowCount] = rowUsed;
            rowSizes[rowCount] = size;
            rowOps[rowCount] = op;
            rowCount++;
            rowUsed += size;
        }

        /** The decoded rows as a memory segment (POST thread, after the reader handed the chunk over). */
        private org.apache.flink.core.memory.MemorySegment rowSegment() {
            if (rowSegment == null) {
                rowSegment = org.apache.flink.core.memory.MemorySegmentFactory.wrap(rowData);
            }
            return rowSegment;
        }

        private int frameLength(int i) {
            return (i + 1 < count ? offsets[i + 1] : completeEnd) - offsets[i];
        }

        private byte[] copyFrame(int i) {
            return java.util.Arrays.copyOfRange(data, offsets[i], offsets[i] + frameLength(i));
        }
    }

    /** The not yet emitted responses of one runtime, rowIds increasing. */
    private static final class ResponseFifo {
        private final ArrayDeque<ResponseChunk> chunks = new ArrayDeque<>();
        private long lastRowId = Long.MIN_VALUE;
    }

    /** The external function's state of one key group in POST's checkpoint. */
    public static final class ExternalStateEntry {
        public int subtask;
        public int keyGroup;
        public long checkpointId;
        public long markerRowId;
        public String format;
        public byte[] state;

        public ExternalStateEntry() {}

        private ExternalStateEntry(
                int subtask, int keyGroup, long checkpointId, long markerRowId, String format, byte[] state) {
            this.subtask = subtask;
            this.keyGroup = keyGroup;
            this.checkpointId = checkpointId;
            this.markerRowId = markerRowId;
            this.format = format;
            this.state = state;
        }
    }

    public static final class BufferedResultState {
        public long rowId;
        public byte[] payload;

        public BufferedResultState() {}

        private BufferedResultState(long rowId, byte[] payload) {
            this.rowId = rowId;
            this.payload = payload;
        }
    }

    private static final class ChannelFrameState {
        private final ByteBuffer lenBuf = ByteBuffer.allocate(4);
        private ByteBuffer payloadBuf = ByteBuffer.allocate(8 * 1024);
        private boolean readingPayload;

        private void ensurePayloadCapacity(int payloadSize) {
            if (payloadBuf.capacity() >= payloadSize) {
                return;
            }
            int cap = payloadBuf.capacity();
            while (cap < payloadSize) {
                cap <<= 1;
            }
            payloadBuf = ByteBuffer.allocate(cap);
        }
    }

    private void ensureFrameBuf(int len) {
        if (frameBuf.length >= len) {
            return;
        }
        int n = frameBuf.length;
        while (n < len) {
            n <<= 1;
        }
        frameBuf = new byte[n];
    }

    private void stopAckWriterThreads() {
        ackWritersRunning = false;
        if (ackWriterThreads != null) {
            for (Thread writer : ackWriterThreads) {
                if (writer != null) {
                    writer.interrupt();
                }
            }
            for (Thread writer : ackWriterThreads) {
                if (writer == null) {
                    continue;
                }
                try {
                    writer.join(1000L);
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    break;
                }
            }
            ackWriterThreads.clear();
        }
        ackWriterThreads = null;
    }

    private void stopAckBroadcastThread() {
        ackBroadcastRunning = false;
        if (ackBroadcastThread != null) {
            ackBroadcastThread.interrupt();
            try {
                ackBroadcastThread.join(1000L);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
        }
        ackBroadcastThread = null;
    }

    private static void writeIntBE(OutputStream out, int value) throws IOException {
        out.write((value >>> 24) & 0xff);
        out.write((value >>> 16) & 0xff);
        out.write((value >>> 8) & 0xff);
        out.write(value & 0xff);
    }

    private static void writeLongBE(OutputStream out, long value) throws IOException {
        out.write((int) ((value >>> 56) & 0xff));
        out.write((int) ((value >>> 48) & 0xff));
        out.write((int) ((value >>> 40) & 0xff));
        out.write((int) ((value >>> 32) & 0xff));
        out.write((int) ((value >>> 24) & 0xff));
        out.write((int) ((value >>> 16) & 0xff));
        out.write((int) ((value >>> 8) & 0xff));
        out.write((int) (value & 0xff));
    }

    private static int readIntBE(BufferedInputStream in) throws IOException {
        final int b1 = in.read();
        final int b2 = in.read();
        final int b3 = in.read();
        final int b4 = in.read();
        if ((b1 | b2 | b3 | b4) < 0) {
            throw new java.io.EOFException("EOF while reading int32");
        }
        return (b1 << 24) | (b2 << 16) | (b3 << 8) | (b4);
    }

    private static int readIntBE(byte[] buf, int p) {
        return ((buf[p] & 0xff) << 24)
                | ((buf[p + 1] & 0xff) << 16)
                | ((buf[p + 2] & 0xff) << 8)
                | (buf[p + 3] & 0xff);
    }

    private static long readLongBE(byte[] buf, int p) {
        return ((long) (buf[p] & 0xff) << 56)
                | ((long) (buf[p + 1] & 0xff) << 48)
                | ((long) (buf[p + 2] & 0xff) << 40)
                | ((long) (buf[p + 3] & 0xff) << 32)
                | ((long) (buf[p + 4] & 0xff) << 24)
                | ((long) (buf[p + 5] & 0xff) << 16)
                | ((long) (buf[p + 6] & 0xff) << 8)
                | (buf[p + 7] & 0xff);
    }

    private static void readFully(BufferedInputStream in, byte[] b, int off, int len)
            throws IOException {
        int n = 0;
        while (n < len) {
            final int r = in.read(b, off + n, len - n);
            if (r < 0) {
                throw new java.io.EOFException("Truncated frame");
            }
            n += r;
        }
    }

    private void stopResponseReaderThreads() {
        responseReadersRunning = false;
        // An interrupt does not end a blocking socket read: end the input of every socket, so each reader
        // returns at once instead of after its join timeout (1 s per runtime at the end of every job).
        if (sockets != null) {
            for (Socket sock : sockets) {
                shutdownInputQuietly(sock);
            }
        }
        if (responseReaderThreads != null) {
            for (int i = 0; i < responseReaderThreads.size(); i++) {
                final Thread reader = responseReaderThreads.get(i);
                if (reader != null) {
                    reader.interrupt();
                }
            }
            for (int i = 0; i < responseReaderThreads.size(); i++) {
                final Thread reader = responseReaderThreads.get(i);
                if (reader == null) {
                    continue;
                }
                try {
                    reader.join(1000L);
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    break;
                }
            }
            responseReaderThreads.clear();
        }
    }

    @Override
    protected void closeInternal() throws Exception {
        IOException error = null;

        flushPendingAcks(true);
        stopAckBroadcastThread();
        stopAckWriterThreads();
        stopResponseReaderThreads();

        codec = null;
        reuseRow = null;
        reuseStreamRecord = null;
        binaryDecode = false;
        binaryRow = null;
        binaryWriter = null;
        resultTargetTypes = null;
        frameBuf = null;
        dynamicBlockBuffer = null;
        bufferedResults = null;
        endpointReconnectAtNanos = null;
        configJson = null;
        dynamicRoutingEnabled = false;
        cachedConnectedCount = 0;
        lastFrameLen = 0;
        routingWidthHint = 0;
        threadedReadEnabled = false;
        asyncResponseQueue = null;
        responseFifos = null;
        fifoFrames = 0;
        asyncReadFailure = null;
        ackQueues = null;
        ackWriterThreads = null;
        ackWritersRunning = false;
        ackTracker = null;
        ackBroadcastThread = null;
        ackBroadcastRunning = false;
        consecutiveMissingSkipMode = false;
        lastSkippedMissingRowId = -1L;

        if (channels != null) {
            for (SocketChannel channel : channels) {
                error = suppress(error, closeQuietly(channel));
            }
        }
        channels = null;
        channelFrameStates = null;
        responseReaderThreads = null;

        if (selector != null) {
            error = suppress(error, closeQuietly(selector));
        }
        selector = null;
        if (readyEndpointQueue != null) {
            readyEndpointQueue.clear();
        }
        readyEndpointQueue = null;
        readyEndpointQueued = null;
        lastMatchedTargetRowIdByEndpoint = null;

        // Close sockets first to sever connections, preventing
        // BufferedOutputStream.close()
        // from attempting a flush on a broken pipe during shutdown.
        if (sockets != null) {
            for (Socket sock : sockets) {
                error = suppress(error, closeQuietly(sock));
            }
        }
        sockets = null;
        socket = null;

        // Now close streams; flush will fail harmlessly since sockets are already
        // closed.
        if (outs != null) {
            for (BufferedOutputStream out : outs) {
                closeQuietly(out);
            }
        }
        outs = null;

        if (ins != null) {
            for (BufferedInputStream in : ins) {
                closeQuietly(in);
            }
        }
        ins = null;

        if (error != null) {
            throw error;
        }
    }

    private static void shutdownInputQuietly(Socket sock) {
        if (sock == null || sock.isClosed() || sock.isInputShutdown()) {
            return;
        }
        try {
            sock.shutdownInput();
        } catch (IOException ignored) {
            // closing anyway
        }
    }
}
