package org.apache.flink.table.runtime.functions.table.externalruntime;

import org.apache.flink.annotation.Internal;
import org.apache.flink.api.common.state.ListState;
import org.apache.flink.api.common.state.ListStateDescriptor;
import org.apache.flink.api.common.typeinfo.TypeHint;
import org.apache.flink.api.common.typeinfo.TypeInformation;
import org.apache.flink.configuration.CheckpointingOptions;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.runtime.state.StateInitializationContext;
import org.apache.flink.runtime.state.StateSnapshotContext;
import org.apache.flink.streaming.api.operators.BoundedOneInput;
import org.apache.flink.streaming.runtime.streamrecord.StreamRecord;
import org.apache.flink.table.data.GenericRowData;
import org.apache.flink.core.memory.MemorySegment;
import org.apache.flink.core.memory.MemorySegmentFactory;
import org.apache.flink.table.data.binary.BinaryRowData;
import org.apache.flink.table.data.binary.BinarySegmentUtils;
import org.apache.flink.table.runtime.typeutils.RowDataSerializer;
import org.apache.flink.table.data.RowData;
import org.apache.flink.table.types.logical.LogicalType;
import org.apache.flink.table.types.logical.RowType;
import org.apache.flink.types.RowKind;

import javax.annotation.Nullable;

import java.io.BufferedInputStream;
import java.io.BufferedOutputStream;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.Serializable;
import java.net.Socket;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicIntegerArray;
import java.util.concurrent.atomic.AtomicLongArray;

/** PRE: sends input rows to the external runtime and emits placeholders. */
@Internal
public final class ExternalRuntimePreOperator extends ExternalRuntimeOperator
        implements BoundedOneInput {

    private static final long serialVersionUID = 1L;
    private static final long AUTO_BATCH_LINGER_NANOS = 5_000_000L;
    private static final long AUTO_BATCH_FLUSH_CHECK_INTERVAL_NANOS = 1_000_000L;
    private static final long AUTO_RECONNECT_SWEEP_INTERVAL_NANOS = 250_000_000L;
    private static final int ASYNC_SEND_QUEUE_CAPACITY = 8192;
    private static final long ASYNC_SEND_ENQUEUE_TIMEOUT_MS = 25L;
    private static final long ASYNC_DRAIN_WAIT_SLEEP_NANOS = 1_000_000L;
    private static final long ASYNC_WRITE_TIMEOUT_MS = 1_000L;
    private static final long ASYNC_WRITE_TIMEOUT_NANOS = ASYNC_WRITE_TIMEOUT_MS * 1_000_000L;
    /**
     * Write timeout before the runtime confirmed the session (first ACK on the socket): the runtime
     * accepts PRE but reads it only once POST has connected too, so a stalled write is not a failure.
     */
    private static final long ASYNC_WRITE_UNCONFIRMED_TIMEOUT_NANOS = 10_000L * 1_000_000L;
    private static final long ASYNC_WRITE_TIMEOUT_SWEEP_NANOS = 50_000_000L;
    private static final long ACK_RETRY_INTERVAL_NANOS = 100_000_000L;
    /**
     * A batch written to a connection that is still open is resent only after this long without an ACK. A busy runtime
     * can hold a batch longer than ACK_RETRY_INTERVAL_NANOS in its queue; resending it then makes the runtime evaluate it
     * twice, which lengthens the queue further (a stable half-throughput mode). Batches of a failed or replaced
     * connection are resent at once.
     */
    private static final long ACK_SAFETY_TIMEOUT_NANOS = 10_000_000_000L;
    private static final long ACK_RETRY_SWEEP_SLEEP_NANOS = 10_000_000L;
    private static final int ACK_DRAIN_EVERY_ROWS = 64;
    /** Max time a partially filled batch (fixed mode) waits before it is flushed to the runtime. */
    private static final long FIXED_BATCH_LINGER_NANOS = 10_000_000L;
    private static final long NO_TIMESTAMP = Long.MIN_VALUE;
    private static final long PENDING_ACK_NO_PROGRESS_TIMEOUT_MS = 30_000L;
    private static final int ACK_FRAME_LEN = 12;
    private static final int ACK_OP = -1;

    private transient List<ExternalRuntimeTcpConfig.ExternalRuntimeEndpoint> endpoints;
    private transient List<EndpointState> endpointStates;
    private transient List<Integer> activeEndpointIndices;
    private transient int batchSize;
    private transient long nextRowId;
    private transient String configJson;
    private transient ByteArrayOutputStream autoBatchBuffer;
    // Auto mode: the task thread only copies the binary rows into a RawBatch; encoder threads (one
    // per runtime) encode the batches, register them for replay and queue them for sending.
    private transient boolean offloadEncode;
    private transient RawBatch rawBatch;
    private transient RowDataSerializer inputSerializer;
    private transient ArrayBlockingQueue<RawBatch> encodeQueue;
    private transient List<Thread> encoderThreads;
    private transient volatile boolean encodersRunning;
    private transient AtomicInteger encodesInFlight;
    private transient java.util.concurrent.atomic.AtomicReference<Throwable> encodeFailure;
    private transient int autoBatchCount;
    private transient long autoBatchFirstRowId;
    private transient long autoBatchFirstBufferedAtNanos;
    private transient long nextAutoBatchFlushCheckAtNanos;
    private transient long nextAutoReconnectSweepAtNanos;
    private transient List<ArrayBlockingQueue<PendingSendBatch>> endpointSendQueues;
    private transient AtomicIntegerArray endpointQueuedBatchCounts;
    private transient ArrayBlockingQueue<PendingSendBatch> sharedAutoSendQueue;
    private transient ArrayBlockingQueue<PendingSendBatch> sharedAutoReplayQueue;
    private transient ArrayBlockingQueue<SendFailure> asyncSendFailures;
    private transient AtomicInteger pendingSendBatches;
    private transient List<Thread> sendWorkerThreads;
    private transient volatile boolean sendWorkerRunning;
    private transient AtomicLongArray endpointWriteStartedAtNanos;
    private transient Thread writeTimeoutWatcherThread;
    private transient volatile boolean writeTimeoutWatcherRunning;
    private transient int nextFailoverEndpointCursor;
    private transient ConcurrentMap<Long, PendingBatch> pendingBatches;
    private transient ArrayBlockingQueue<Long> ackedRowWatermarks;
    private transient List<Thread> ackReaderThreads;
    private transient volatile boolean ackReadersRunning;
    private transient Thread resendPendingBatchesThread;
    private transient volatile boolean resendPendingBatchesRunning;
    private transient int ackDrainCountdown;
    private transient long highestAckedRowId;
    private transient ListState<PendingBatchState> pendingBatchesState;
    private transient ListState<Long> nextRowIdState;
    private transient RowData[] binaryPlaceholders;
    private transient RowDataSerializer placeholderSerializer;

    // Fixed mode: placeholders are held back until the batch carrying their row has been sent
    private transient boolean holdPlaceholders;
    private transient long[] heldTimestamps;
    private transient byte[] heldKinds;
    private transient int heldHead;
    private transient int heldSize;
    private transient long heldOldestAtNanos;
    private transient boolean lingerTimerPending;
    private transient StreamRecord<RowData> heldEmitRecord;

    // Stateful functions (state=global|keyed): see ExternalRuntimeStatefulPre
    private static final long STATEFUL_TICK_MS = 10L;
    private static final int STATEFUL_TICK_EVERY_ROWS = 256;
    private transient ExternalRuntimeStatefulPre statefulPre;
    private transient int[] stateKeyIndices;
    private transient LogicalType[] stateKeyTypes;
    private transient ByteArrayOutputStream stateKeyBytes;
    private transient int statefulTickCountdown;

    public ExternalRuntimePreOperator(String conf, RowType rowType) {
        super(conf, rowType, null);
    }

    @Override
    public void initializeState(StateInitializationContext context) throws Exception {
        super.initializeState(context);
        pendingBatchesState =
                context.getOperatorStateStore()
                        .getListState(
                                new ListStateDescriptor<>(
                                        "external-runtime-pre-pending-batches",
                                        TypeInformation.of(new TypeHint<PendingBatchState>() {})));
        nextRowIdState =
                context.getOperatorStateStore()
                        .getListState(
                                new ListStateDescriptor<>(
                                        "external-runtime-pre-next-row-id",
                                        TypeInformation.of(Long.class)));

        this.pendingBatches = new ConcurrentHashMap<>();
        this.nextRowId = 0L;

        if (context.isRestored()) {
            for (Long restoredNextRowId : nextRowIdState.get()) {
                if (restoredNextRowId != null) {
                    this.nextRowId = restoredNextRowId;
                }
            }
            for (PendingBatchState restoredPendingBatch : pendingBatchesState.get()) {
                if (restoredPendingBatch == null || restoredPendingBatch.payload == null) {
                    continue;
                }
                pendingBatches.put(
                        restoredPendingBatch.firstRowId,
                        new PendingBatch(
                                restoredPendingBatch.firstRowId,
                                restoredPendingBatch.firstRowId
                                        + Math.max(1, restoredPendingBatch.rowCount)
                                        - 1L,
                                restoredPendingBatch.rowCount,
                                restoredPendingBatch.payload,
                                0L));
            }
        }
    }

    @Override
    public void snapshotState(StateSnapshotContext context) throws Exception {
        super.snapshotState(context);
        awaitEncoders();
        drainAckedRowWatermarks();

        final List<PendingBatchState> pendingSnapshot =
                new ArrayList<>(pendingBatches == null ? 0 : pendingBatches.size() + 1);
        if (pendingBatches != null) {
            for (PendingBatch pendingBatch : pendingBatches.values()) {
                pendingSnapshot.add(
                        new PendingBatchState(
                                pendingBatch.firstRowId,
                                pendingBatch.rowCount,
                                pendingBatch.payload));
            }
        }
        if (offloadEncode && rawBatch != null && rawBatch.count > 0) {
            pendingSnapshot.add(
                    new PendingBatchState(
                            rawBatch.firstRowId,
                            rawBatch.count,
                            rawBatch.encode(
                                    codec,
                                    new ByteArrayOutputStream(tcpConfig.getBufferSize()),
                                    new BinaryRowData(inputRowType.getFieldCount()),
                                    payloadFieldIndicesArray)));
        }
        if (sharedAutoSendQueue != null && autoBatchCount > 0 && autoBatchBuffer != null) {
            pendingSnapshot.add(
                    new PendingBatchState(
                            autoBatchFirstRowId,
                            autoBatchCount,
                            autoBatchBuffer.toByteArray()));
        }
        pendingBatchesState.update(pendingSnapshot);
        nextRowIdState.update(java.util.Collections.singletonList(nextRowId));
    }

    @Override
    protected Role role() {
        return Role.PRE;
    }

    @Override
    protected void openInternal() throws Exception {
        final int subtaskIndex = getRuntimeContext().getTaskInfo().getIndexOfThisSubtask();
        final int totalSubtasks = getRuntimeContext().getTaskInfo().getNumberOfParallelSubtasks();
        if (tcpConfig.isStateful()) {
            openStateful(subtaskIndex, totalSubtasks);
            return;
        }
        this.endpoints = tcpConfig.selectEndpoints(subtaskIndex, totalSubtasks);
        this.endpointStates = new ArrayList<>(endpoints.size());
        this.activeEndpointIndices = new ArrayList<>(endpoints.size());
        final int configuredBatchSize = Math.max(1, tcpConfig.getBatchSize());
        this.configJson = buildConfigJson();
        final boolean autoParallelismEnabled = tcpConfig.isAutoParallelismEnabled();
        this.batchSize = configuredBatchSize;
        this.holdPlaceholders = !autoParallelismEnabled;
        if (holdPlaceholders) {
            // At most batchSize - 1 unflushed rows per endpoint plus the row being appended.
            final int capacity = (int) Math.min(Integer.MAX_VALUE - 8L, (long) endpoints.size() * batchSize + 16L);
            this.heldTimestamps = new long[capacity];
            this.heldKinds = new byte[capacity];
            this.heldEmitRecord = new StreamRecord<>(null);
        } else {
            this.heldTimestamps = null;
            this.heldKinds = null;
            this.heldEmitRecord = null;
        }
        this.heldHead = 0;
        this.heldSize = 0;
        this.heldOldestAtNanos = 0L;
        this.lingerTimerPending = false;
        this.endpointSendQueues = autoParallelismEnabled ? null : new ArrayList<>(endpoints.size());
        this.endpointQueuedBatchCounts = autoParallelismEnabled ? null : new AtomicIntegerArray(endpoints.size());
        this.sharedAutoSendQueue =
                autoParallelismEnabled
                        ? new ArrayBlockingQueue<>(ASYNC_SEND_QUEUE_CAPACITY * Math.max(1, endpoints.size()))
                        : null;
        this.sharedAutoReplayQueue =
                autoParallelismEnabled
                        ? new ArrayBlockingQueue<>(ASYNC_SEND_QUEUE_CAPACITY * Math.max(1, endpoints.size()))
                        : null;
        this.asyncSendFailures = new ArrayBlockingQueue<>(ASYNC_SEND_QUEUE_CAPACITY);
        this.pendingSendBatches = new AtomicInteger(0);
        this.sendWorkerThreads = new ArrayList<>(endpoints.size());
        this.sendWorkerRunning = true;
        this.endpointWriteStartedAtNanos = new AtomicLongArray(endpoints.size());
        this.writeTimeoutWatcherThread = null;
        this.writeTimeoutWatcherRunning = false;
        this.nextFailoverEndpointCursor = 0;
        this.autoBatchBuffer = autoParallelismEnabled ? new ByteArrayOutputStream(tcpConfig.getBufferSize()) : null;
        this.autoBatchCount = 0;
        this.autoBatchFirstRowId = 0L;
        this.autoBatchFirstBufferedAtNanos = 0L;
        this.ackedRowWatermarks =
                autoParallelismEnabled
                        ? new ArrayBlockingQueue<>(ASYNC_SEND_QUEUE_CAPACITY * Math.max(1, endpoints.size()))
                        : null;
        this.ackReaderThreads = autoParallelismEnabled ? new ArrayList<>(endpoints.size()) : null;
        this.ackReadersRunning = autoParallelismEnabled;
        this.resendPendingBatchesThread = null;
        this.resendPendingBatchesRunning = false;
        this.ackDrainCountdown = ACK_DRAIN_EVERY_ROWS;
        this.highestAckedRowId = -1L;
        if (autoParallelismEnabled && pendingBatches == null) {
            this.pendingBatches = new ConcurrentHashMap<>();
        } else if (!autoParallelismEnabled) {
            this.pendingBatches = null;
        }

        for (ExternalRuntimeTcpConfig.ExternalRuntimeEndpoint endpoint : endpoints) {
            endpointStates.add(new EndpointState(endpoint, tcpConfig.getBufferSize()));
            if (endpointSendQueues != null) {
                endpointSendQueues.add(new ArrayBlockingQueue<>(ASYNC_SEND_QUEUE_CAPACITY));
            }
        }

        final int configuredParallelism = tcpConfig.getRuntimeParallelism();
        final int fixedActiveTarget =
                configuredParallelism > 0
                        ? Math.min(configuredParallelism, endpointStates.size())
                        : endpointStates.size();
        final int initialActiveTarget = autoParallelismEnabled ? endpointStates.size() : fixedActiveTarget;
        activateEndpoints(initialActiveTarget);
        if (activeEndpointIndices.isEmpty()) {
            throw new IOException("ExternalRuntimePreOperator could not connect to any runtime endpoint.");
        }
        updatePrimarySocket();

        final long nowNanos = System.nanoTime();
        this.nextAutoBatchFlushCheckAtNanos = nowNanos + AUTO_BATCH_FLUSH_CHECK_INTERVAL_NANOS;
        this.nextAutoReconnectSweepAtNanos = nowNanos + AUTO_RECONNECT_SWEEP_INTERVAL_NANOS;

        this.codec = new ExternalRuntimeBinaryCodec(
                true,
                payloadWireTypes,
                payloadWriteTypes.toArray(new LogicalType[0]),
                payloadSourceRoots,
                payloadSourcePrecision,
                payloadSourceScale,
                payloadTimestampPrecision,
                null,
                null,
                null,
                false);

        if (!autoParallelismEnabled) {
            this.nextRowId = 0L;
        }

        for (int i = 0; i < endpointStates.size(); i++) {
            final int endpointIndex = i;
            final Thread worker =
                    new Thread(
                            autoParallelismEnabled
                                    ? () -> runAutoSendWorker(endpointIndex)
                                    : () -> runSendWorker(endpointIndex, endpointSendQueues.get(endpointIndex)),
                            "external-runtime-pre-send-" + endpointIndex);
            worker.setDaemon(true);
            sendWorkerThreads.add(worker);
            worker.start();
        }
        if (autoParallelismEnabled) {
            for (int i = 0; i < endpointStates.size(); i++) {
                final int endpointIndex = i;
                final Thread reader =
                        new Thread(
                                () -> runAckReader(endpointIndex),
                                "external-runtime-pre-ack-" + endpointIndex);
                reader.setDaemon(true);
                ackReaderThreads.add(reader);
                reader.start();
            }
            startWriteTimeoutWatcher();
            startPendingBatchResender();
            resendPendingBatchesAfterRestore();
            startEncoders();
        }

        LOG.info(
                "ExternalRuntimePreOperator connected to {} runtime(s) (rowType={}, sentConfigBytes={}, batchSize={}, restoredPendingBatches={})",
                activeEndpointIndices.size(),
                inputRowType,
                configJson.getBytes(StandardCharsets.UTF_8).length,
                batchSize,
                pendingBatches == null ? 0 : pendingBatches.size());
    }

    private void openStateful(int subtaskIndex, int totalSubtasks) throws IOException {
        if (!tcpConfig.isAutoParallelismEnabled()) {
            throw new IllegalArgumentException(
                    "Stateful external functions (state=" + tcpConfig.getStateMode().wireName()
                            + ") need parallelism=auto.");
        }
        final Configuration jobConfig = getContainingTask().getJobConfiguration();
        if (CheckpointingOptions.isUnalignedCheckpointEnabled(jobConfig)) {
            throw new IllegalArgumentException(
                    "Stateful external functions need aligned checkpoints: an unaligned barrier would overtake the"
                            + " rows whose state the snapshot covers.");
        }
        final boolean checkpointing = CheckpointingOptions.isCheckpointingEnabled(jobConfig);
        if (!checkpointing) {
            LOG.warn(
                    "Stateful external function without checkpointing: a runtime failure restarts the moved key"
                            + " groups from their initial state.");
        }
        final List<String> keyNames = tcpConfig.getStateKeyFieldNames();
        this.stateKeyIndices = new int[keyNames.size()];
        this.stateKeyTypes = new LogicalType[keyNames.size()];
        final List<String> inputNames = inputRowType.getFieldNames();
        for (int i = 0; i < keyNames.size(); i++) {
            final int idx = inputNames.indexOf(keyNames.get(i));
            if (idx < 0) {
                throw new IllegalArgumentException(
                        "External runtime stateKey field '" + keyNames.get(i) + "' is not an input field " + inputNames);
            }
            final LogicalType type = inputRowType.getTypeAt(idx);
            if (!ExternalRuntimeStateProtocol.isSupportedKeyType(type)) {
                throw new IllegalArgumentException(
                        "External runtime stateKey field '" + keyNames.get(i) + "' has unsupported type " + type);
            }
            stateKeyIndices[i] = idx;
            stateKeyTypes[i] = type;
        }
        this.stateKeyBytes = new ByteArrayOutputStream(64);
        this.statefulTickCountdown = STATEFUL_TICK_EVERY_ROWS;
        this.holdPlaceholders = false;
        this.configJson = buildConfigJson();
        this.batchSize = Math.max(1, tcpConfig.getBatchSize());
        this.codec = new ExternalRuntimeBinaryCodec(
                true,
                payloadWireTypes,
                payloadWriteTypes.toArray(new LogicalType[0]),
                payloadSourceRoots,
                payloadSourcePrecision,
                payloadSourceScale,
                payloadTimestampPrecision,
                null,
                null,
                null,
                false);
        final String handshake = configJson;
        final int connectTimeoutMs = tcpConfig.getConnectTimeoutMs();
        this.statefulPre =
                new ExternalRuntimeStatefulPre(
                        tcpConfig.selectEndpoints(subtaskIndex, totalSubtasks),
                        tcpConfig,
                        batchSize,
                        checkpointing,
                        new ExternalRuntimeStatefulPre.Dialer() {
                            @Override
                            public Socket dial(String host, int port) throws IOException {
                                return connectSocket(host, port, connectTimeoutMs);
                            }

                            @Override
                            public void handshake(BufferedOutputStream out) throws IOException {
                                writeLengthPrefixedJson(out, handshake);
                            }
                        });
        statefulPre.open(nextRowId);
        scheduleStatefulTick();
    }

    private void scheduleStatefulTick() {
        getProcessingTimeService()
                .registerTimer(
                        getProcessingTimeService().getCurrentProcessingTime() + STATEFUL_TICK_MS,
                        time -> {
                            if (statefulPre != null) {
                                statefulPre.tick();
                                scheduleStatefulTick();
                            }
                        });
    }

    private int keyGroupOf(RowData row) {
        if (stateKeyIndices.length == 0) {
            return 0;
        }
        stateKeyBytes.reset();
        for (int i = 0; i < stateKeyIndices.length; i++) {
            ExternalRuntimeStateProtocol.appendKeyBytes(stateKeyBytes, row, stateKeyIndices[i], stateKeyTypes[i]);
        }
        final byte[] bytes = stateKeyBytes.toByteArray();
        return ExternalRuntimeStateProtocol.keyGroup(bytes, bytes.length, tcpConfig.getKeyGroups());
    }

    private void appendStatefulRow(RowData row) throws IOException {
        final int keyGroup = keyGroupOf(row);
        final long rowId = nextRowId++;
        final int len =
                codec.encodeFrameToScratch(
                        row, payloadFieldIndicesArray, rowId, stateKeyIndices.length == 0 ? -1 : keyGroup);
        statefulPre.appendRow(codec.scratchFrame(), len, rowId, keyGroup);
        if (--statefulTickCountdown <= 0) {
            statefulTickCountdown = STATEFUL_TICK_EVERY_ROWS;
            statefulPre.tick();
        }
    }

    @Override
    public void notifyCheckpointComplete(long checkpointId) throws Exception {
        super.notifyCheckpointComplete(checkpointId);
        if (statefulPre != null) {
            statefulPre.checkpointComplete(checkpointId);
        }
    }

    @Override
    protected void processElementInternal(StreamRecord<RowData> element) throws Exception {
        if (!holdPlaceholders) {
            super.processElementInternal(element);
            return;
        }
        final RowData inRow = element.getValue();
        final RowKind kind = inRow.getRowKind();
        appendRowToBinary(inRow);
        holdPlaceholder(kind, element.hasTimestamp() ? element.getTimestamp() : NO_TIMESTAMP);
        emitFlushedPlaceholders();
        if (heldSize > 0 && !lingerTimerPending) {
            scheduleLingerTimer(heldOldestAtNanos);
        }
    }

    private void holdPlaceholder(RowKind kind, long timestamp) throws IOException {
        if (heldSize == heldKinds.length) {
            // Cannot happen with the sizing above; flush rather than overflow.
            flushAllAndEmitPlaceholders();
        }
        if (heldSize == 0) {
            heldOldestAtNanos = System.nanoTime();
        }
        int tail = heldHead + heldSize;
        if (tail >= heldKinds.length) {
            tail -= heldKinds.length;
        }
        heldKinds[tail] = kind.toByteValue();
        heldTimestamps[tail] = timestamp;
        heldSize++;
    }

    /** Emits held placeholders whose rows are no longer in an unflushed endpoint batch. */
    private void emitFlushedPlaceholders() {
        if (heldSize == 0) {
            return;
        }
        long bound = nextRowId;
        for (int i = 0; i < endpointStates.size(); i++) {
            final EndpointState state = endpointStates.get(i);
            if (state.batchCount > 0 && state.firstRowId < bound) {
                bound = state.firstRowId;
            }
        }
        final long firstHeldRowId = nextRowId - heldSize;
        final long flushed = bound - firstHeldRowId;
        if (flushed > 0) {
            emitHeldPlaceholders((int) Math.min(flushed, heldSize));
        }
    }

    private void emitHeldPlaceholders(int count) {
        for (int i = 0; i < count; i++) {
            final RowData placeholder = createPlaceholderRow(RowKind.fromByteValue(heldKinds[heldHead]));
            final long timestamp = heldTimestamps[heldHead];
            heldEmitRecord.replace(placeholder);
            if (timestamp == NO_TIMESTAMP) {
                heldEmitRecord.eraseTimestamp();
            } else {
                heldEmitRecord.setTimestamp(timestamp);
            }
            output.collect(heldEmitRecord);
            if (++heldHead == heldKinds.length) {
                heldHead = 0;
            }
        }
        heldSize -= count;
        if (heldSize == 0) {
            heldHead = 0;
        } else {
            heldOldestAtNanos = System.nanoTime();
        }
    }

    private void flushAllAndEmitPlaceholders() throws IOException {
        final IOException error = tryFlushRemaining();
        if (error != null) {
            throw error;
        }
        emitHeldPlaceholders(heldSize);
    }

    private void scheduleLingerTimer(long oldestAtNanos) {
        lingerTimerPending = true;
        final long delayMillis =
                Math.max(1L, (oldestAtNanos + FIXED_BATCH_LINGER_NANOS - System.nanoTime()) / 1_000_000L);
        getProcessingTimeService()
                .registerTimer(
                        getProcessingTimeService().getCurrentProcessingTime() + delayMillis,
                        time -> onLingerTimer());
    }

    private void onLingerTimer() throws Exception {
        lingerTimerPending = false;
        if (!holdPlaceholders || heldSize == 0 || endpointStates == null) {
            return;
        }
        final long age = System.nanoTime() - heldOldestAtNanos;
        if (age >= FIXED_BATCH_LINGER_NANOS) {
            flushAllAndEmitPlaceholders();
        } else {
            scheduleLingerTimer(heldOldestAtNanos);
        }
    }

    @Override
    public void prepareSnapshotPreBarrier(long checkpointId) throws Exception {
        super.prepareSnapshotPreBarrier(checkpointId);
        if (statefulPre != null) {
            statefulPre.snapshot(checkpointId);
            return;
        }
        // Everything received before the barrier must be sent and its placeholder emitted before
        // the barrier is forwarded, otherwise the placeholder would land in the next epoch.
        if (holdPlaceholders && endpointStates != null) {
            flushAllAndEmitPlaceholders();
        }
    }

    @Override
    protected RowData processRow(RowData inRow) throws Exception {
        if (statefulPre != null) {
            appendStatefulRow(inRow);
            return createPlaceholderRow(inRow.getRowKind());
        }
        if (tcpConfig.isAutoParallelismEnabled()) {
            if (--ackDrainCountdown <= 0) {
                drainAckedRowWatermarks();
                ackDrainCountdown = ACK_DRAIN_EVERY_ROWS;
            }
            appendRowToBinary(inRow);
            return createPlaceholderRow(inRow.getRowKind());
        }
        appendRowToBinary(inRow);
        return createPlaceholderRow(inRow.getRowKind());
    }

    @Override
    public void endInput() throws Exception {
        if (statefulPre != null) {
            statefulPre.finish();
            return;
        }
        final IOException error = tryFlushRemaining();
        if (holdPlaceholders && error == null && heldKinds != null) {
            emitHeldPlaceholders(heldSize);
        }
        if (tcpConfig.isAutoParallelismEnabled()) {
            waitForPendingBatchAcknowledgements();
        }
        waitForPendingSends();
        drainAsyncSendFailures();
        if (error != null) {
            throw error;
        }
    }

    private void drainAckedRowWatermarks() {
        if (ackedRowWatermarks == null || pendingBatches == null) {
            return;
        }
        long newHighestAckedRowId = highestAckedRowId;
        Long ackedRowWatermark;
        while ((ackedRowWatermark = ackedRowWatermarks.poll()) != null) {
            if (ackedRowWatermark > newHighestAckedRowId) {
                newHighestAckedRowId = ackedRowWatermark;
            }
        }
        if (newHighestAckedRowId <= highestAckedRowId) {
            return;
        }
        highestAckedRowId = newHighestAckedRowId;
        for (Map.Entry<Long, PendingBatch> entry : pendingBatches.entrySet()) {
            final PendingBatch pendingBatch = entry.getValue();
            if (pendingBatch == null || pendingBatch.lastRowId > highestAckedRowId) {
                continue;
            }
            pendingBatches.remove(entry.getKey(), pendingBatch);
        }
    }

    private void resendPendingBatchesAfterRestore() throws IOException {
        if (pendingBatches == null || pendingBatches.isEmpty()) {
            return;
        }
        final long nowNanos = System.nanoTime();
        for (PendingBatch pendingBatch : pendingBatches.values()) {
            pendingBatch.lastSendNanos = nowNanos;
            enqueueAutoReplayBatch(pendingBatch);
        }
    }

    private void startPendingBatchResender() {
        resendPendingBatchesRunning = true;
        resendPendingBatchesThread =
                new Thread(this::runPendingBatchResender, "external-runtime-pre-resend");
        resendPendingBatchesThread.setDaemon(true);
        resendPendingBatchesThread.start();
    }

    private void stopPendingBatchResender() {
        resendPendingBatchesRunning = false;
        if (resendPendingBatchesThread != null) {
            resendPendingBatchesThread.interrupt();
            try {
                resendPendingBatchesThread.join(1000L);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
        }
        resendPendingBatchesThread = null;
    }

    private void runPendingBatchResender() {
        while (resendPendingBatchesRunning) {
            try {
                drainAckedRowWatermarks();
                final long now = System.nanoTime();
                if (pendingBatches != null) {
                    for (PendingBatch pendingBatch : pendingBatches.values()) {
                        final long age = now - pendingBatch.lastSendNanos;
                        if (age < ACK_RETRY_INTERVAL_NANOS) {
                            continue;
                        }
                        if (age < ACK_SAFETY_TIMEOUT_NANOS && !sentConnectionGone(pendingBatch)) {
                            // still queued for sending, or written to a connection that is still open:
                            // the runtime has it, its ACK comes once the runtime's queue reaches it
                            continue;
                        }
                        pendingBatch.lastSendNanos = now;
                        enqueueAutoReplayBatch(pendingBatch);
                    }
                }
                TimeUnit.NANOSECONDS.sleep(ACK_RETRY_SWEEP_SLEEP_NANOS);
            } catch (IOException e) {
                if (sendWorkerRunning) {
                    LOG.warn(
                            "ExternalRuntimePreOperator pending-batch resend sweep hit IO error; continuing.",
                            e);
                }
            } catch (InterruptedException e) {
                if (!resendPendingBatchesRunning) {
                    return;
                }
            } catch (Throwable t) {
                LOG.warn("ExternalRuntimePreOperator pending-batch resend sweep failed; continuing.", t);
            }
        }
    }

    /** True if the batch was written to a connection that has failed or been replaced since. */
    private boolean sentConnectionGone(PendingBatch pendingBatch) {
        final Socket sentSocket = pendingBatch.sentSocket;
        final int sentEndpoint = pendingBatch.sentEndpoint;
        if (sentSocket == null || sentEndpoint < 0 || endpointStates == null || sentEndpoint >= endpointStates.size()) {
            return false;
        }
        final EndpointState endpointState = endpointStates.get(sentEndpoint);
        synchronized (endpointState) {
            return endpointState.socket != sentSocket || sentSocket.isClosed();
        }
    }

    private void runAckReader(int endpointIndex) {
        while (ackReadersRunning) {
            Socket ackSocket = null;
            try {
                final EndpointState endpointState = endpointStates.get(endpointIndex);
                final BufferedInputStream in;
                synchronized (endpointState) {
                    in = endpointState.in;
                    ackSocket = endpointState.socket;
                }
                if (in == null) {
                    tryReconnectEndpointForAutoWorker(endpointIndex);
                    TimeUnit.MILLISECONDS.sleep(2L);
                    continue;
                }
                final long rowId = readAckRowId(in);
                if (!endpointState.sessionConfirmed && endpointState.socket == ackSocket) {
                    endpointState.sessionConfirmed = true;
                }
                while (ackReadersRunning) {
                    if (ackedRowWatermarks.offer(rowId, 10L, TimeUnit.MILLISECONDS)) {
                        break;
                    }
                }
            } catch (InterruptedException e) {
                if (!ackReadersRunning) {
                    return;
                }
            } catch (IOException e) {
                if (!ackReadersRunning || endpointStates == null || endpointIndex >= endpointStates.size()) {
                    return;
                }
                final EndpointState endpointState = endpointStates.get(endpointIndex);
                if (closeEndpointIfCurrent(endpointState, ackSocket)) {
                    removeActiveEndpoint(endpointIndex);
                    updatePrimarySocket();
                }
            }
        }
    }

    private void waitForPendingBatchAcknowledgements() throws IOException {
        long lastPendingCount = pendingBatches == null ? 0L : pendingBatches.size();
        long lastProgressNanos = System.nanoTime();
        while (hasUnacknowledgedPendingBatches()) {
            drainAckedRowWatermarks();
            drainAsyncSendFailures();
            final long pendingCount = pendingBatches == null ? 0L : pendingBatches.size();
            final long now = System.nanoTime();
            if (pendingCount < lastPendingCount) {
                lastPendingCount = pendingCount;
                lastProgressNanos = now;
            } else if (pendingCount > 0
                    && now - lastProgressNanos >= pendingAckNoProgressTimeoutNanos()) {
                throw new IOException(
                        "Timed out waiting for pending external runtime batch acknowledgements; "
                                + pendingCount
                                + " batch(es) still outstanding.");
            }
            try {
                TimeUnit.NANOSECONDS.sleep(ASYNC_DRAIN_WAIT_SLEEP_NANOS);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                throw new IOException("Interrupted while waiting for pending batch acknowledgements.", e);
            }
        }
    }

    private boolean hasUnacknowledgedPendingBatches() {
        return pendingBatches != null && !pendingBatches.isEmpty();
    }

    private long pendingAckNoProgressTimeoutNanos() {
        final long timeoutMs =
                Math.max(
                        PENDING_ACK_NO_PROGRESS_TIMEOUT_MS,
                        (long) tcpConfig.getFailoverReconnectBackoffMs() * 10L);
        return timeoutMs * 1_000_000L;
    }

    private long readAckRowId(BufferedInputStream in) throws IOException {
        final int frameLen = readIntBE(in);
        if (frameLen != ACK_FRAME_LEN) {
            throw new IOException("ExternalRuntimePreOperator received invalid ACK frame length: " + frameLen);
        }
        final byte[] ackFrame = new byte[ACK_FRAME_LEN];
        readFully(in, ackFrame, 0, ACK_FRAME_LEN);
        final int op = readIntBE(ackFrame, 0);
        if (op != ACK_OP) {
            throw new IOException("ExternalRuntimePreOperator expected ACK frame but received op=" + op);
        }
        return readLongBE(ackFrame, 4);
    }

    private static void readFully(BufferedInputStream in, byte[] target, int offset, int length)
            throws IOException {
        int read = 0;
        while (read < length) {
            final int bytesRead = in.read(target, offset + read, length - read);
            if (bytesRead < 0) {
                throw new IOException("EOF while reading PRE acknowledgement frame");
            }
            read += bytesRead;
        }
    }

    private static int readIntBE(BufferedInputStream in) throws IOException {
        final int b1 = in.read();
        final int b2 = in.read();
        final int b3 = in.read();
        final int b4 = in.read();
        if ((b1 | b2 | b3 | b4) < 0) {
            throw new IOException("EOF while reading PRE acknowledgement length");
        }
        return (b1 << 24) | (b2 << 16) | (b3 << 8) | b4;
    }

    private static int readIntBE(byte[] buf, int pos) {
        return ((buf[pos] & 0xff) << 24)
                | ((buf[pos + 1] & 0xff) << 16)
                | ((buf[pos + 2] & 0xff) << 8)
                | (buf[pos + 3] & 0xff);
    }

    private static long readLongBE(byte[] buf, int pos) {
        return ((long) (buf[pos] & 0xff) << 56)
                | ((long) (buf[pos + 1] & 0xff) << 48)
                | ((long) (buf[pos + 2] & 0xff) << 40)
                | ((long) (buf[pos + 3] & 0xff) << 32)
                | ((long) (buf[pos + 4] & 0xff) << 24)
                | ((long) (buf[pos + 5] & 0xff) << 16)
                | ((long) (buf[pos + 6] & 0xff) << 8)
                | (buf[pos + 7] & 0xff);
    }

    private void appendRowToBinary(RowData row) throws IOException {
        if (endpointStates == null || endpointStates.isEmpty()) {
            throw new IOException("ExternalRuntimePreOperator output stream not initialized");
        }
        drainAsyncSendFailures();
        final long nowNanos = System.nanoTime();
        if (nowNanos >= nextAutoReconnectSweepAtNanos) {
            maybeReconnectAutoEndpoints();
            nextAutoReconnectSweepAtNanos = nowNanos + AUTO_RECONNECT_SWEEP_INTERVAL_NANOS;
        }
        if (sharedAutoSendQueue != null) {
            appendRowToAutoBatch(row, nowNanos);
            return;
        }
        final int endpointIndex = selectActiveEndpointIndex(nextRowId);
        final EndpointState endpointState = endpointStates.get(endpointIndex);
        if (endpointState.batchCount == 0) {
            endpointState.firstBufferedAtNanos = nowNanos;
            endpointState.firstRowId = nextRowId;
        }
        codec.writeFramedRow(endpointState.batchBuffer, row, payloadFieldIndicesArray, nextRowId);
        endpointState.batchCount++;
        if (endpointState.batchCount >= batchSize) {
            flushBatch(endpointIndex);
        } else if (sharedAutoSendQueue != null
                && activeEndpointIndices.size() > 1
                && nowNanos >= nextAutoBatchFlushCheckAtNanos) {
            flushStaleActiveBatches(nowNanos);
            nextAutoBatchFlushCheckAtNanos = nowNanos + AUTO_BATCH_FLUSH_CHECK_INTERVAL_NANOS;
        }
        nextRowId++;
    }

    private void appendRowToAutoBatch(RowData row, long nowNanos) throws IOException {
        if (offloadEncode) {
            appendRowToRawBatch(row, nowNanos);
            return;
        }
        if (autoBatchBuffer == null) {
            throw new IOException("ExternalRuntimePreOperator auto batch buffer not initialized");
        }
        if (autoBatchCount == 0) {
            autoBatchFirstRowId = nextRowId;
            autoBatchFirstBufferedAtNanos = nowNanos;
        }
        codec.writeFramedRow(autoBatchBuffer, row, payloadFieldIndicesArray, nextRowId);
        autoBatchCount++;
        if (autoBatchCount >= batchSize) {
            flushAutoBatch(false);
        } else if (nowNanos >= nextAutoBatchFlushCheckAtNanos) {
            if (autoBatchFirstBufferedAtNanos > 0L
                    && nowNanos - autoBatchFirstBufferedAtNanos >= AUTO_BATCH_LINGER_NANOS) {
                flushAutoBatch(true);
            }
            nextAutoBatchFlushCheckAtNanos = nowNanos + AUTO_BATCH_FLUSH_CHECK_INTERVAL_NANOS;
        }
        nextRowId++;
    }

    private void appendRowToRawBatch(RowData row, long nowNanos) throws IOException {
        final Throwable failure = encodeFailure.get();
        if (failure != null) {
            throw new IOException("ExternalRuntimePreOperator encoder failed", failure);
        }
        final BinaryRowData binary =
                row instanceof BinaryRowData ? (BinaryRowData) row : inputSerializer.toBinaryRow(row);
        if (rawBatch == null) {
            rawBatch = new RawBatch(Math.max(64 * 1024, batchSize * 64), batchSize);
        }
        if (rawBatch.count == 0) {
            rawBatch.firstRowId = nextRowId;
            rawBatch.firstAtNanos = nowNanos;
        }
        rawBatch.add(binary);
        if (rawBatch.count >= batchSize) {
            submitRawBatch(false);
        } else if (nowNanos >= nextAutoBatchFlushCheckAtNanos) {
            if (nowNanos - rawBatch.firstAtNanos >= AUTO_BATCH_LINGER_NANOS) {
                submitRawBatch(true);
            }
            nextAutoBatchFlushCheckAtNanos = nowNanos + AUTO_BATCH_FLUSH_CHECK_INTERVAL_NANOS;
        }
        nextRowId++;
    }

    private void submitRawBatch(boolean forceFlush) throws IOException {
        if (rawBatch == null || rawBatch.count == 0) {
            return;
        }
        final RawBatch batch = rawBatch;
        batch.forceFlush = forceFlush;
        rawBatch = null;
        encodesInFlight.incrementAndGet();
        try {
            while (!encodeQueue.offer(batch, 10L, TimeUnit.MILLISECONDS)) {
                final Throwable failure = encodeFailure.get();
                if (failure != null || !encodersRunning) {
                    encodesInFlight.decrementAndGet();
                    throw new IOException("ExternalRuntimePreOperator encoder failed or stopped", failure);
                }
            }
        } catch (InterruptedException e) {
            encodesInFlight.decrementAndGet();
            Thread.currentThread().interrupt();
            throw new IOException("Interrupted while handing a batch to the encoders.", e);
        }
    }

    /** Waits until every submitted batch is encoded, registered in pendingBatches and queued for sending. */
    private void awaitEncoders() throws IOException {
        if (!offloadEncode) {
            return;
        }
        while (encodesInFlight.get() > 0) {
            final Throwable failure = encodeFailure.get();
            if (failure != null) {
                throw new IOException("ExternalRuntimePreOperator encoder failed", failure);
            }
            try {
                TimeUnit.MICROSECONDS.sleep(50L);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                throw new IOException("Interrupted while waiting for the encoders.", e);
            }
        }
    }

    private void startEncoders() {
        offloadEncode = statefulPre == null && sharedAutoSendQueue != null;
        if (!offloadEncode) {
            return;
        }
        inputSerializer = new RowDataSerializer(inputRowType);
        final int encoders = Math.max(1, endpointStates.size());
        encodeQueue = new ArrayBlockingQueue<>(2 * encoders);
        encoderThreads = new ArrayList<>(encoders);
        encodesInFlight = new AtomicInteger(0);
        encodeFailure = new java.util.concurrent.atomic.AtomicReference<>();
        encodersRunning = true;
        for (int i = 0; i < encoders; i++) {
            final ExternalRuntimeBinaryCodec encoderCodec = newPayloadCodec();
            final Thread encoder = new Thread(() -> runEncoder(encoderCodec), "external-runtime-pre-encode-" + i);
            encoder.setDaemon(true);
            encoderThreads.add(encoder);
            encoder.start();
        }
    }

    private ExternalRuntimeBinaryCodec newPayloadCodec() {
        return new ExternalRuntimeBinaryCodec(
                true,
                payloadWireTypes,
                payloadWriteTypes.toArray(new LogicalType[0]),
                payloadSourceRoots,
                payloadSourcePrecision,
                payloadSourceScale,
                payloadTimestampPrecision,
                null,
                null,
                null,
                false);
    }

    private void runEncoder(ExternalRuntimeBinaryCodec encoderCodec) {
        final ByteArrayOutputStream out = new ByteArrayOutputStream(tcpConfig.getBufferSize());
        final BinaryRowData view = new BinaryRowData(inputRowType.getFieldCount());
        while (encodersRunning) {
            final RawBatch batch;
            try {
                batch = encodeQueue.poll(50L, TimeUnit.MILLISECONDS);
            } catch (InterruptedException e) {
                if (!encodersRunning) {
                    return;
                }
                continue;
            }
            if (batch == null) {
                continue;
            }
            try {
                final byte[] payload = batch.encode(encoderCodec, out, view, payloadFieldIndicesArray);
                PendingBatch pending = null;
                if (pendingBatches != null) {
                    pending =
                            new PendingBatch(
                                    batch.firstRowId,
                                    batch.firstRowId + batch.count - 1L,
                                    batch.count,
                                    payload,
                                    System.nanoTime());
                    pendingBatches.put(batch.firstRowId, pending);
                }
                final PendingSendBatch send =
                        new PendingSendBatch(-1, payload, batch.count, batch.forceFlush, pending);
                while (encodersRunning && sendWorkerRunning) {
                    if (sharedAutoSendQueue.offer(send, ASYNC_SEND_ENQUEUE_TIMEOUT_MS, TimeUnit.MILLISECONDS)) {
                        pendingSendBatches.incrementAndGet();
                        break;
                    }
                }
            } catch (Throwable t) {
                encodeFailure.compareAndSet(null, t);
            } finally {
                encodesInFlight.decrementAndGet();
            }
        }
    }

    private void stopEncoders() {
        encodersRunning = false;
        if (encoderThreads == null) {
            return;
        }
        for (Thread encoder : encoderThreads) {
            encoder.interrupt();
        }
        for (Thread encoder : encoderThreads) {
            try {
                encoder.join(1000L);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                break;
            }
        }
        encoderThreads = null;
    }

    /** Copies of the binary input rows of one batch (task thread), encoded by an encoder thread. */
    private static final class RawBatch {
        private byte[] data;
        private int used;
        private int[] offsets;
        private int[] sizes;
        private int count;
        private long firstRowId;
        private long firstAtNanos;
        private boolean forceFlush;

        private RawBatch(int capacityBytes, int capacityRows) {
            this.data = new byte[capacityBytes];
            this.offsets = new int[Math.max(16, capacityRows)];
            this.sizes = new int[Math.max(16, capacityRows)];
        }

        private void add(BinaryRowData row) {
            final int size = row.getSizeInBytes();
            if (used + size > data.length) {
                data = java.util.Arrays.copyOf(data, Math.max(data.length * 2, used + size));
            }
            if (count == offsets.length) {
                offsets = java.util.Arrays.copyOf(offsets, count * 2);
                sizes = java.util.Arrays.copyOf(sizes, count * 2);
            }
            BinarySegmentUtils.copyToBytes(row.getSegments(), row.getOffset(), data, used, size);
            offsets[count] = used;
            sizes[count] = size;
            count++;
            used += size;
        }

        private byte[] encode(
                ExternalRuntimeBinaryCodec codec,
                ByteArrayOutputStream out,
                BinaryRowData view,
                int[] payloadFieldIndices)
                throws IOException {
            out.reset();
            final MemorySegment segment = MemorySegmentFactory.wrap(data);
            for (int i = 0; i < count; i++) {
                view.pointTo(segment, offsets[i], sizes[i]);
                codec.writeFramedRow(out, view, payloadFieldIndices, firstRowId + i);
            }
            return out.toByteArray();
        }
    }

    private int selectActiveEndpointIndex(long rowId) throws IOException {
        ensureActiveEndpoints();
        final int activeCount = activeEndpointIndices.size();
        final int routeIndex = tcpConfig.selectEndpointIndex(rowId, activeCount);
        return activeEndpointIndices.get(routeIndex);
    }

    private void maybeReconnectAutoEndpoints() throws IOException {
        if (!tcpConfig.isAutoParallelismEnabled() || endpointStates == null) {
            return;
        }
        boolean added = false;
        for (int i = 0; i < endpointStates.size(); i++) {
            if (activeEndpointIndices.contains(i)) {
                continue;
            }
            if (connectEndpoint(i)) {
                activeEndpointIndices.add(i);
                added = true;
            }
        }
        if (added) {
            activeEndpointIndices.sort(Integer::compareTo);
            updatePrimarySocket();
        }
    }

    private void flushBatch(int endpointIndex) throws IOException {
        flushBatch(endpointIndex, false);
    }

    private void flushAutoBatch(boolean forceFlush) throws IOException {
        if (autoBatchBuffer == null || autoBatchBuffer.size() == 0 || autoBatchCount <= 0) {
            autoBatchCount = 0;
            autoBatchFirstRowId = 0L;
            autoBatchFirstBufferedAtNanos = 0L;
            return;
        }
        final long batchFirstRowId = autoBatchFirstRowId;
        final int rowsInBatch = autoBatchCount;
        final byte[] payload = autoBatchBuffer.toByteArray();
        autoBatchBuffer.reset();
        autoBatchCount = 0;
        autoBatchFirstRowId = 0L;
        autoBatchFirstBufferedAtNanos = 0L;
        if (pendingBatches != null) {
            final PendingBatch pending =
                    new PendingBatch(
                            batchFirstRowId,
                            batchFirstRowId + rowsInBatch - 1L,
                            rowsInBatch,
                            payload,
                            System.nanoTime());
            pendingBatches.put(batchFirstRowId, pending);
            enqueueAutoSendBatch(pending, forceFlush);
        } else {
            enqueueAutoSendBatch(payload, rowsInBatch, forceFlush);
        }
    }

    private void flushBatch(int endpointIndex, boolean forceFlush) throws IOException {
        final EndpointState endpointState = endpointStates.get(endpointIndex);
        final ByteArrayOutputStream buffer = endpointState.batchBuffer;
        if (buffer.size() == 0) {
            endpointState.batchCount = 0;
            endpointState.firstBufferedAtNanos = 0L;
            return;
        }

        final int rowsInBatch = endpointState.batchCount;
        final byte[] payload = buffer.toByteArray();
        buffer.reset();
        endpointState.batchCount = 0;
        endpointState.firstBufferedAtNanos = 0L;

        enqueueSendBatch(endpointIndex, payload, rowsInBatch, forceFlush);
    }

    private void flushStaleActiveBatches(long nowNanos) throws IOException {
        if (activeEndpointIndices == null || activeEndpointIndices.isEmpty()) {
            return;
        }
        for (int i = 0; i < activeEndpointIndices.size(); i++) {
            final int endpointIndex = activeEndpointIndices.get(i);
            final EndpointState endpointState = endpointStates.get(endpointIndex);
            if (endpointState.batchCount <= 0 || endpointState.firstBufferedAtNanos <= 0L) {
                continue;
            }
            if (nowNanos - endpointState.firstBufferedAtNanos >= AUTO_BATCH_LINGER_NANOS) {
                flushBatch(endpointIndex, true);
            }
        }
    }

    private void enqueueSendBatch(int endpointIndex, byte[] payload, int rowsInBatch, boolean forceFlush)
            throws IOException {
        if (!sendWorkerRunning || endpointSendQueues == null) {
            throw new IOException("ExternalRuntimePreOperator async sender is not running.");
        }
        if (endpointIndex < 0 || endpointIndex >= endpointSendQueues.size()) {
            throw new IOException(
                    "ExternalRuntimePreOperator async sender endpoint index out of range: "
                            + endpointIndex);
        }
        drainAsyncSendFailures();
        final PendingSendBatch batch = new PendingSendBatch(endpointIndex, payload, rowsInBatch, forceFlush);
        final ArrayBlockingQueue<PendingSendBatch> sendQueue = endpointSendQueues.get(endpointIndex);
        if (sendQueue == null) {
            throw new IOException(
                    "ExternalRuntimePreOperator async sender queue not initialized for endpoint "
                            + endpointIndex);
        }
        try {
            if (sendQueue.offer(batch, ASYNC_SEND_ENQUEUE_TIMEOUT_MS, TimeUnit.MILLISECONDS)) {
                pendingSendBatches.incrementAndGet();
                if (endpointQueuedBatchCounts != null
                        && endpointIndex >= 0
                        && endpointIndex < endpointQueuedBatchCounts.length()) {
                    endpointQueuedBatchCounts.incrementAndGet(endpointIndex);
                }
                return;
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IOException("Interrupted while enqueueing async send batch.", e);
        }

        final IOException queueSaturated = new IOException(
                "ExternalRuntimePreOperator async send queue saturated for endpoint "
                        + endpointIndex
                        + "; triggering failover.");
        handleEndpointFailure(endpointIndex, queueSaturated, payload, rowsInBatch);
    }

    private void enqueueAutoSendBatch(byte[] payload, int rowsInBatch, boolean forceFlush)
            throws IOException {
        enqueueAutoBatch(sharedAutoSendQueue, payload, rowsInBatch, forceFlush, false, null);
    }

    private void enqueueAutoSendBatch(PendingBatch pending, boolean forceFlush) throws IOException {
        enqueueAutoBatch(sharedAutoSendQueue, pending.payload, pending.rowCount, forceFlush, false, pending);
    }

    private void enqueueAutoReplayBatch(byte[] payload, int rowsInBatch, boolean forceFlush)
            throws IOException {
        enqueueAutoBatch(sharedAutoReplayQueue, payload, rowsInBatch, forceFlush, true, null);
    }

    private void enqueueAutoReplayBatch(PendingBatch pending) throws IOException {
        pending.sentSocket = null;
        pending.sentEndpoint = -1;
        enqueueAutoBatch(sharedAutoReplayQueue, pending.payload, pending.rowCount, true, true, pending);
    }

    private void enqueueAutoBatch(
            ArrayBlockingQueue<PendingSendBatch> queue,
            byte[] payload,
            int rowsInBatch,
            boolean forceFlush,
            boolean replay,
            @Nullable PendingBatch pending)
            throws IOException {
        if (!sendWorkerRunning || queue == null) {
            throw new IOException("ExternalRuntimePreOperator auto async sender is not running.");
        }
        drainAsyncSendFailures();
        final PendingSendBatch batch = new PendingSendBatch(-1, payload, rowsInBatch, forceFlush, pending);
        try {
            while (sendWorkerRunning) {
                if (queue.offer(batch, ASYNC_SEND_ENQUEUE_TIMEOUT_MS, TimeUnit.MILLISECONDS)) {
                    pendingSendBatches.incrementAndGet();
                    return;
                }
                drainAsyncSendFailures();
            }
            throw new IOException(
                    replay
                            ? "ExternalRuntimePreOperator auto replay sender stopped while enqueueing."
                            : "ExternalRuntimePreOperator auto sender stopped while enqueueing.");
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IOException(
                    replay
                            ? "Interrupted while enqueueing auto replay batch."
                            : "Interrupted while enqueueing auto async send batch.",
                    e);
        }
    }

    private void runSendWorker(
            int endpointIndex, ArrayBlockingQueue<PendingSendBatch> endpointSendQueue) {
        while (sendWorkerRunning || (endpointSendQueue != null && !endpointSendQueue.isEmpty())) {
            final PendingSendBatch batch;
            try {
                batch = endpointSendQueue.poll(100, TimeUnit.MILLISECONDS);
            } catch (InterruptedException e) {
                if (!sendWorkerRunning) {
                    break;
                }
                continue;
            }
            if (batch == null) {
                continue;
            }
            Socket sendSocket = null;
            try {
                final EndpointState endpointState = endpointStates.get(endpointIndex);
                final BufferedOutputStream out;
                synchronized (endpointState) {
                    out = endpointState.out;
                    sendSocket = endpointState.socket;
                }
                if (out == null) {
                    throw new IOException(
                            "Runtime endpoint output stream not available: "
                                    + endpointState.endpoint.getHost()
                                    + ':'
                                    + endpointState.endpoint.getSendPort());
                }
                markEndpointWriteStarted(endpointIndex);
                try {
                    out.write(batch.payload);
                    // Keep delivery semantics identical to fixed-parallel mode so POST does not
                    // wait on rows that are still buffered in PRE after scale-up.
                    out.flush();
                } finally {
                    clearEndpointWriteStarted(endpointIndex);
                }
            } catch (IOException ioe) {
                if (asyncSendFailures != null) {
                    while (!asyncSendFailures.offer(new SendFailure(batch, endpointIndex, ioe, sendSocket))) {
                        asyncSendFailures.poll();
                    }
                }
            } finally {
                pendingSendBatches.decrementAndGet();
                if (endpointQueuedBatchCounts != null
                        && endpointIndex >= 0
                        && endpointIndex < endpointQueuedBatchCounts.length()) {
                    endpointQueuedBatchCounts.decrementAndGet(endpointIndex);
                }
            }
        }
    }

    private void runAutoSendWorker(int endpointIndex) {
        while (sendWorkerRunning
                || (sharedAutoReplayQueue != null && !sharedAutoReplayQueue.isEmpty())
                || (sharedAutoSendQueue != null && !sharedAutoSendQueue.isEmpty())) {
            final EndpointState endpointState = endpointStates.get(endpointIndex);
            final BufferedOutputStream out;
            final Socket sendSocket;
            synchronized (endpointState) {
                out = endpointState.out;
                sendSocket = endpointState.socket;
            }
            if (out == null) {
                tryReconnectEndpointForAutoWorker(endpointIndex);
                try {
                    TimeUnit.MILLISECONDS.sleep(2L);
                } catch (InterruptedException e) {
                    if (!sendWorkerRunning) {
                        break;
                    }
                }
                continue;
            }
            final PendingSendBatch batch;
            try {
                PendingSendBatch nextBatch =
                        sharedAutoReplayQueue == null ? null : sharedAutoReplayQueue.poll();
                if (nextBatch == null) {
                    nextBatch =
                            sharedAutoSendQueue == null
                                    ? null
                                    : sharedAutoSendQueue.poll(50L, TimeUnit.MILLISECONDS);
                }
                batch = nextBatch;
            } catch (InterruptedException e) {
                if (!sendWorkerRunning) {
                    break;
                }
                continue;
            }
            if (batch == null) {
                continue;
            }

            try {
                markEndpointWriteStarted(endpointIndex);
                try {
                    out.write(batch.payload);
                    out.flush();
                } finally {
                    clearEndpointWriteStarted(endpointIndex);
                }
                if (batch.pending != null) {
                    batch.pending.sentEndpoint = endpointIndex;
                    batch.pending.sentSocket = sendSocket;
                    batch.pending.lastSendNanos = System.nanoTime();
                }
            } catch (IOException ioe) {
                if (batch.pending != null) {
                    // the failed connection gets closed; the resend sweep then sees it gone
                    batch.pending.sentEndpoint = endpointIndex;
                    batch.pending.sentSocket = sendSocket;
                }
                if (asyncSendFailures != null) {
                    while (!asyncSendFailures.offer(new SendFailure(batch, endpointIndex, ioe, sendSocket))) {
                        asyncSendFailures.poll();
                    }
                }
            } finally {
                pendingSendBatches.decrementAndGet();
            }
        }
    }

    private void tryReconnectEndpointForAutoWorker(int endpointIndex) {
        try {
            connectEndpoint(endpointIndex);
        } catch (IOException ioe) {
            if (LOG.isDebugEnabled()) {
                LOG.debug(
                        "ExternalRuntimePreOperator auto worker failed reconnect for endpoint {}:{}.",
                        endpointStates.get(endpointIndex).endpoint.getHost(),
                        endpointStates.get(endpointIndex).endpoint.getSendPort(),
                        ioe);
            }
        }
    }

    private void handleEndpointFailure(int failedEndpointIndex, IOException cause) throws IOException {
        handleEndpointFailure(failedEndpointIndex, cause, null, 0, null);
    }

    private void handleEndpointFailure(
            int failedEndpointIndex, IOException cause, byte[] extraPendingBytes, int extraPendingRows)
            throws IOException {
        handleEndpointFailure(failedEndpointIndex, cause, extraPendingBytes, extraPendingRows, null);
    }

    /**
     * @param failedSocket the socket the failure happened on; when the endpoint has reconnected since,
     *     the failure is stale and the new connection stays open. {@code null} closes the current one.
     */
    private void handleEndpointFailure(
            int failedEndpointIndex,
            IOException cause,
            byte[] extraPendingBytes,
            int extraPendingRows,
            @Nullable Socket failedSocket)
            throws IOException {
        if (!tcpConfig.isAutoParallelismEnabled()) {
            throw cause;
        }
        final EndpointState failedState = endpointStates.get(failedEndpointIndex);
        if (closeEndpointIfCurrent(failedState, failedSocket)) {
            removeActiveEndpoint(failedEndpointIndex);
            updatePrimarySocket();
        }
        if (extraPendingBytes != null && extraPendingBytes.length > 0) {
            enqueueAutoReplayBatch(extraPendingBytes, Math.max(1, extraPendingRows), true);
        }
    }

    private List<PendingSendBatch> drainQueuedBatchesForEndpoint(int endpointIndex) {
        final List<PendingSendBatch> drained = new ArrayList<>();
        if (endpointSendQueues == null
                || endpointIndex < 0
                || endpointIndex >= endpointSendQueues.size()) {
            return drained;
        }
        final ArrayBlockingQueue<PendingSendBatch> sendQueue = endpointSendQueues.get(endpointIndex);
        if (sendQueue == null) {
            return drained;
        }
        PendingSendBatch batch;
        while ((batch = sendQueue.poll()) != null) {
            pendingSendBatches.decrementAndGet();
            if (endpointQueuedBatchCounts != null
                    && endpointIndex >= 0
                    && endpointIndex < endpointQueuedBatchCounts.length()) {
                endpointQueuedBatchCounts.decrementAndGet(endpointIndex);
            }
            drained.add(batch);
        }
        return drained;
    }

    private void drainAsyncSendFailures() throws IOException {
        if (asyncSendFailures == null) {
            return;
        }
        SendFailure failure;
        while ((failure = asyncSendFailures.poll()) != null) {
            handleEndpointFailure(
                    failure.failedEndpointIndex,
                    new IOException("Asynchronous send failed for runtime endpoint.", failure.cause),
                    failure.batch.payload,
                    failure.batch.rowsInBatch,
                    failure.socket);
        }
    }

    private int selectFailoverEndpoint() throws IOException {
        ensureActiveEndpoints();
        if (activeEndpointIndices.isEmpty()) {
            return -1;
        }
        final int activeSize = activeEndpointIndices.size();
        final int start = Math.floorMod(nextFailoverEndpointCursor, activeSize);
        int bestEndpointIndex = activeEndpointIndices.get(start);
        int bestLoad = estimateEndpointLoad(bestEndpointIndex);
        for (int offset = 1; offset < activeSize; offset++) {
            final int candidateEndpointIndex = activeEndpointIndices.get((start + offset) % activeSize);
            final int candidateLoad = estimateEndpointLoad(candidateEndpointIndex);
            if (candidateLoad < bestLoad) {
                bestEndpointIndex = candidateEndpointIndex;
                bestLoad = candidateLoad;
                if (bestLoad <= 0) {
                    break;
                }
            }
        }
        nextFailoverEndpointCursor = (start + 1) % activeSize;
        return bestEndpointIndex;
    }

    private int estimateEndpointLoad(int endpointIndex) {
        int load = 0;
        if (endpointIndex >= 0 && endpointIndex < endpointStates.size()) {
            load += Math.max(0, endpointStates.get(endpointIndex).batchCount);
        }
        if (endpointQueuedBatchCounts != null
                && endpointIndex >= 0
                && endpointIndex < endpointQueuedBatchCounts.length()) {
            load += Math.max(0, endpointQueuedBatchCounts.get(endpointIndex));
        }
        return load;
    }

    private void ensureActiveEndpoints() throws IOException {
        if (!activeEndpointIndices.isEmpty()) {
            return;
        }
        if (activateEndpoints(1) == 0) {
            throw new IOException("ExternalRuntimePreOperator has no active runtime endpoints.");
        }
    }

    private int activateEndpoints(int targetActive) throws IOException {
        int activated = 0;
        for (int i = 0; i < endpointStates.size() && activeEndpointIndices.size() < targetActive; i++) {
            if (activeEndpointIndices.contains(i)) {
                continue;
            }
            if (connectEndpoint(i)) {
                activeEndpointIndices.add(i);
                activated++;
            }
        }
        updatePrimarySocket();
        return activated;
    }

    private boolean connectEndpoint(int endpointIndex) throws IOException {
        final EndpointState endpointState = endpointStates.get(endpointIndex);
        // The send worker, the ACK reader and the task thread all reconnect: one dial at a time, or
        // the runtime sees two PRE connections and drops the session.
        synchronized (endpointState) {
            return connectEndpointLocked(endpointState);
        }
    }

    private boolean connectEndpointLocked(EndpointState endpointState) throws IOException {
        if (endpointState.out != null
                && endpointState.socket != null
                && (!tcpConfig.isAutoParallelismEnabled() || endpointState.in != null)) {
            return true;
        }
        final long now = System.nanoTime();
        if (endpointState.nextReconnectAtNanos > now) {
            return false;
        }

        Socket candidateSocket = null;
        BufferedInputStream candidateIn = null;
        BufferedOutputStream candidateOut = null;
        try {
            candidateSocket = connectSocket(
                    endpointState.endpoint.getHost(),
                    endpointState.endpoint.getSendPort(),
                    tcpConfig.getConnectTimeoutMs());
            candidateSocket.setTcpNoDelay(true);
            if (tcpConfig.isAutoParallelismEnabled()) {
                candidateIn =
                        new BufferedInputStream(candidateSocket.getInputStream(), tcpConfig.getBufferSize());
            }
            candidateOut = new BufferedOutputStream(candidateSocket.getOutputStream(), tcpConfig.getBufferSize());
            writeLengthPrefixedJson(candidateOut, configJson);
            candidateOut.flush();

            endpointState.sessionConfirmed = !tcpConfig.isAutoParallelismEnabled();
            endpointState.in = candidateIn;
            endpointState.out = candidateOut;
            endpointState.socket = candidateSocket;
            endpointState.nextReconnectAtNanos = 0L;
            return true;
        } catch (IOException e) {
            closeQuietly(candidateIn);
            closeQuietly(candidateOut);
            closeQuietly(candidateSocket);
            endpointState.nextReconnectAtNanos = now + (long) tcpConfig.getFailoverReconnectBackoffMs() * 1_000_000L;
            if (!tcpConfig.isAutoParallelismEnabled()) {
                throw e;
            }
            LOG.warn(
                    "ExternalRuntimePreOperator could not connect to endpoint {}:{}; will retry.",
                    endpointState.endpoint.getHost(),
                    endpointState.endpoint.getSendPort(),
                    e);
            return false;
        }
    }

    private void removeActiveEndpoint(int endpointIndex) {
        for (int i = activeEndpointIndices.size() - 1; i >= 0; i--) {
            if (activeEndpointIndices.get(i) == endpointIndex) {
                activeEndpointIndices.remove(i);
            }
        }
    }

    /** Closes the endpoint if {@code failedSocket} is still its connection (or is null). */
    private boolean closeEndpointIfCurrent(EndpointState endpointState, @Nullable Socket failedSocket) {
        synchronized (endpointState) {
            if (failedSocket != null && endpointState.socket != failedSocket) {
                closeQuietly(failedSocket);
                return false;
            }
            closeEndpoint(endpointState, true);
            return true;
        }
    }

    private void closeEndpoint(EndpointState endpointState, boolean failed) {
        synchronized (endpointState) {
            closeEndpointLocked(endpointState, failed);
        }
    }

    private void closeEndpointLocked(EndpointState endpointState, boolean failed) {
        endpointState.sessionConfirmed = false;
        closeQuietly(endpointState.in);
        closeQuietly(endpointState.out);
        closeQuietly(endpointState.socket);
        endpointState.in = null;
        endpointState.out = null;
        endpointState.socket = null;
        endpointState.firstBufferedAtNanos = 0L;
        endpointState.nextReconnectAtNanos = failed
                ? System.nanoTime() + (long) tcpConfig.getFailoverReconnectBackoffMs() * 1_000_000L
                : 0L;
    }

    private void updatePrimarySocket() {
        this.socket = null;
        if (activeEndpointIndices == null || endpointStates == null) {
            return;
        }
        for (int endpointIndex : activeEndpointIndices) {
            final EndpointState endpointState = endpointStates.get(endpointIndex);
            if (endpointState.socket != null) {
                this.socket = endpointState.socket;
                return;
            }
        }
    }

    private IOException tryFlushRemaining() {
        IOException error = null;
        if (endpointStates == null) {
            return null;
        }
        if (sharedAutoSendQueue != null) {
            try {
                if (offloadEncode) {
                    submitRawBatch(true);
                    awaitEncoders();
                }
                flushAutoBatch(true);
            } catch (IOException e) {
                error = suppress(error, e);
            }
            return error;
        }
        for (int i = 0; i < endpointStates.size(); i++) {
            try {
                flushBatch(i, true);
            } catch (IOException e) {
                error = suppress(error, e);
            }
        }
        return error;
    }

    private void waitForPendingSends() throws IOException {
        while (pendingSendBatches != null && pendingSendBatches.get() > 0) {
            drainAsyncSendFailures();
            try {
                TimeUnit.NANOSECONDS.sleep(ASYNC_DRAIN_WAIT_SLEEP_NANOS);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                throw new IOException("Interrupted while waiting for async sends to drain.", e);
            }
        }
    }

    private void stopSendWorker() {
        sendWorkerRunning = false;
        if (sendWorkerThreads != null) {
            for (int i = 0; i < sendWorkerThreads.size(); i++) {
                final Thread worker = sendWorkerThreads.get(i);
                if (worker != null) {
                    worker.interrupt();
                }
            }
            for (int i = 0; i < sendWorkerThreads.size(); i++) {
                final Thread worker = sendWorkerThreads.get(i);
                if (worker == null) {
                    continue;
                }
                try {
                    worker.join(1000L);
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    break;
                }
            }
            sendWorkerThreads.clear();
        }
        sendWorkerThreads = null;
    }

    private void stopAckReaders() {
        ackReadersRunning = false;
        // An interrupt does not end a blocking socket read: end the input of every socket, so each ack
        // reader returns at once instead of after its join timeout (1 s per runtime at the end of every job).
        if (endpointStates != null) {
            for (EndpointState endpointState : endpointStates) {
                final java.net.Socket sock = endpointState.socket;
                if (sock != null && !sock.isClosed() && !sock.isInputShutdown()) {
                    try {
                        sock.shutdownInput();
                    } catch (IOException ignored) {
                        // closing anyway
                    }
                }
            }
        }
        if (ackReaderThreads != null) {
            for (Thread reader : ackReaderThreads) {
                if (reader != null) {
                    reader.interrupt();
                }
            }
            for (Thread reader : ackReaderThreads) {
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
            ackReaderThreads.clear();
        }
        ackReaderThreads = null;
    }

    private void startWriteTimeoutWatcher() {
        writeTimeoutWatcherRunning = true;
        writeTimeoutWatcherThread = new Thread(this::runWriteTimeoutWatcher, "external-runtime-pre-send-timeout");
        writeTimeoutWatcherThread.setDaemon(true);
        writeTimeoutWatcherThread.start();
    }

    private void stopWriteTimeoutWatcher() {
        writeTimeoutWatcherRunning = false;
        if (writeTimeoutWatcherThread != null) {
            writeTimeoutWatcherThread.interrupt();
            try {
                writeTimeoutWatcherThread.join(1000L);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
        }
        writeTimeoutWatcherThread = null;
    }

    private void runWriteTimeoutWatcher() {
        while (writeTimeoutWatcherRunning) {
            try {
                if (!sendWorkerRunning
                        || endpointStates == null
                        || endpointWriteStartedAtNanos == null) {
                    TimeUnit.MILLISECONDS.sleep(10L);
                    continue;
                }
                final long nowNanos = System.nanoTime();
                final int limit = Math.min(endpointStates.size(), endpointWriteStartedAtNanos.length());
                for (int endpointIndex = 0; endpointIndex < limit; endpointIndex++) {
                    final long writeStartedAtNanos = endpointWriteStartedAtNanos.get(endpointIndex);
                    if (writeStartedAtNanos <= 0L) {
                        continue;
                    }
                    final long writeTimeoutNanos =
                            endpointStates.get(endpointIndex).sessionConfirmed
                                    ? ASYNC_WRITE_TIMEOUT_NANOS
                                    : ASYNC_WRITE_UNCONFIRMED_TIMEOUT_NANOS;
                    if (nowNanos - writeStartedAtNanos < writeTimeoutNanos) {
                        continue;
                    }
                    if (!endpointWriteStartedAtNanos.compareAndSet(
                            endpointIndex, writeStartedAtNanos, 0L)) {
                        continue;
                    }
                    final EndpointState endpointState = endpointStates.get(endpointIndex);
                    if (endpointState.socket == null && endpointState.out == null) {
                        continue;
                    }
                    LOG.warn(
                            "ExternalRuntimePreOperator send to endpoint {}:{} exceeded {} ms (session confirmed: {}); closing socket to trigger failover/reconnect.",
                            endpointState.endpoint.getHost(),
                            endpointState.endpoint.getSendPort(),
                            writeTimeoutNanos / 1_000_000L,
                            endpointState.sessionConfirmed);
                    removeActiveEndpoint(endpointIndex);
                    closeEndpoint(endpointState, true);
                    updatePrimarySocket();
                }
                TimeUnit.NANOSECONDS.sleep(ASYNC_WRITE_TIMEOUT_SWEEP_NANOS);
            } catch (InterruptedException e) {
                if (!writeTimeoutWatcherRunning) {
                    return;
                }
            } catch (Throwable t) {
                LOG.warn("ExternalRuntimePreOperator write-timeout watcher failed; continuing.", t);
            }
        }
    }

    private void markEndpointWriteStarted(int endpointIndex) {
        if (endpointWriteStartedAtNanos == null
                || endpointIndex < 0
                || endpointIndex >= endpointWriteStartedAtNanos.length()) {
            return;
        }
        endpointWriteStartedAtNanos.set(endpointIndex, System.nanoTime());
    }

    private void clearEndpointWriteStarted(int endpointIndex) {
        if (endpointWriteStartedAtNanos == null
                || endpointIndex < 0
                || endpointIndex >= endpointWriteStartedAtNanos.length()) {
            return;
        }
        endpointWriteStartedAtNanos.set(endpointIndex, 0L);
    }

    @Override
    protected void closeInternal() throws Exception {
        IOException error = null;

        if (statefulPre != null) {
            statefulPre.close();
            statefulPre = null;
        }
        stopPendingBatchResender();
        stopWriteTimeoutWatcher();

        // Best-effort flush during close; ignore errors since remote may have
        // disconnected
        try {
            waitForPendingBatchAcknowledgements();
            waitForPendingSends();
            drainAckedRowWatermarks();
            drainAsyncSendFailures();
        } catch (Exception e) {
            LOG.debug("ExternalRuntimePreOperator best-effort flush failed during close.", e);
        }
        stopAckReaders();
        stopEncoders();
        stopSendWorker();

        // Close sockets first to sever connections, preventing
        // BufferedOutputStream.close()
        // from attempting a flush on a broken pipe during shutdown.
        if (endpointStates != null) {
            for (EndpointState endpointState : endpointStates) {
                error = suppress(error, closeQuietly(endpointState.socket));
                endpointState.socket = null;
            }
        }

        // Now close output streams; flush will fail harmlessly since sockets are
        // already closed.
        if (endpointStates != null) {
            for (EndpointState endpointState : endpointStates) {
                closeQuietly(endpointState.in);
                endpointState.in = null;
                closeQuietly(endpointState.out);
                endpointState.out = null;
            }
        }

        codec = null;

        if (endpointStates != null) {
            for (EndpointState endpointState : endpointStates) {
                endpointState.batchBuffer.reset();
                endpointState.batchCount = 0;
                endpointState.nextReconnectAtNanos = 0L;
                endpointState.firstBufferedAtNanos = 0L;
            }
        }
        endpointStates = null;
        activeEndpointIndices = null;
        heldTimestamps = null;
        heldKinds = null;
        heldEmitRecord = null;
        heldHead = 0;
        heldSize = 0;
        lingerTimerPending = false;
        holdPlaceholders = false;
        configJson = null;
        autoBatchBuffer = null;
        autoBatchCount = 0;
        autoBatchFirstRowId = 0L;
        autoBatchFirstBufferedAtNanos = 0L;
        nextAutoBatchFlushCheckAtNanos = 0L;
        nextAutoReconnectSweepAtNanos = 0L;
        endpointSendQueues = null;
        endpointQueuedBatchCounts = null;
        sharedAutoSendQueue = null;
        sharedAutoReplayQueue = null;
        ackedRowWatermarks = null;
        asyncSendFailures = null;
        pendingSendBatches = null;
        sendWorkerRunning = false;
        ackReadersRunning = false;
        ackReaderThreads = null;
        highestAckedRowId = -1L;
        endpointWriteStartedAtNanos = null;
        writeTimeoutWatcherRunning = false;
        writeTimeoutWatcherThread = null;
        resendPendingBatchesRunning = false;
        resendPendingBatchesThread = null;
        pendingBatches = null;
        nextFailoverEndpointCursor = 0;
        socket = null;

        if (error != null) {
            throw error;
        }
    }

    private static final class EndpointState {
        private final ExternalRuntimeTcpConfig.ExternalRuntimeEndpoint endpoint;
        private final ByteArrayOutputStream batchBuffer;
        private volatile Socket socket;
        private volatile BufferedInputStream in;
        private volatile BufferedOutputStream out;
        /** The runtime paired this socket into a session (an ACK arrived on it). */
        private volatile boolean sessionConfirmed;
        private int batchCount;
        private long nextReconnectAtNanos;
        private long firstBufferedAtNanos;
        /** Row id of the first row in the current (unflushed) batch; valid while batchCount > 0. */
        private long firstRowId;

        private EndpointState(
                ExternalRuntimeTcpConfig.ExternalRuntimeEndpoint endpoint, int initialBufferSize) {
            this.endpoint = endpoint;
            this.batchBuffer = new ByteArrayOutputStream(initialBufferSize);
            this.batchCount = 0;
            this.nextReconnectAtNanos = 0L;
            this.firstBufferedAtNanos = 0L;
        }
    }

    public static final class PendingBatchState implements Serializable {
        public long firstRowId;
        public int rowCount;
        public byte[] payload;

        public PendingBatchState() {}

        private PendingBatchState(long firstRowId, int rowCount, byte[] payload) {
            this.firstRowId = firstRowId;
            this.rowCount = rowCount;
            this.payload = payload;
        }
    }

    private static final class PendingBatch {
        private final long firstRowId;
        private final long lastRowId;
        private final int rowCount;
        private final byte[] payload;
        private volatile long lastSendNanos;
        /** The connection the batch was last written to (null: queued, not written yet). */
        private volatile Socket sentSocket;
        private volatile int sentEndpoint = -1;

        private PendingBatch(
                long firstRowId,
                long lastRowId,
                int rowCount,
                byte[] payload,
                long lastSendNanos) {
            this.firstRowId = firstRowId;
            this.lastRowId = lastRowId;
            this.rowCount = rowCount;
            this.payload = payload;
            this.lastSendNanos = lastSendNanos;
        }
    }

    private static final class PendingSendBatch {
        private final int endpointIndex;
        private final byte[] payload;
        private final int rowsInBatch;
        private final boolean forceFlush;
        @Nullable private final PendingBatch pending;

        private PendingSendBatch(
                int endpointIndex, byte[] payload, int rowsInBatch, boolean forceFlush) {
            this(endpointIndex, payload, rowsInBatch, forceFlush, null);
        }

        private PendingSendBatch(
                int endpointIndex,
                byte[] payload,
                int rowsInBatch,
                boolean forceFlush,
                @Nullable PendingBatch pending) {
            this.endpointIndex = endpointIndex;
            this.payload = payload;
            this.rowsInBatch = rowsInBatch;
            this.forceFlush = forceFlush;
            this.pending = pending;
        }
    }

    private static final class SendFailure {
        private final PendingSendBatch batch;
        private final int failedEndpointIndex;
        private final IOException cause;
        @Nullable private final Socket socket;

        private SendFailure(
                PendingSendBatch batch, int failedEndpointIndex, IOException cause, @Nullable Socket socket) {
            this.batch = batch;
            this.failedEndpointIndex = failedEndpointIndex;
            this.cause = cause;
            this.socket = socket;
        }
    }

    /**
     * Placeholders are all-null rows that only carry a row kind. BinaryRowData lets the serializer
     * copy bytes directly.
     */
    private RowData createPlaceholderRow(RowKind kind) {
        final int kindIndex = kind.toByteValue();
        if (binaryPlaceholders == null) {
            binaryPlaceholders = new RowData[RowKind.values().length];
            placeholderSerializer = new RowDataSerializer(inputRowType);
        }
        RowData placeholder = binaryPlaceholders[kindIndex];
        if (placeholder == null) {
            final GenericRowData generic = new GenericRowData(inputFieldCount);
            generic.setRowKind(kind);
            placeholder = placeholderSerializer.toBinaryRow(generic).copy();
            binaryPlaceholders[kindIndex] = placeholder;
        }
        return placeholder;
    }

    private RowData createGenericPlaceholderRow(RowKind kind) {
        switch (kind) {
            case INSERT:
                if (insertPlaceholder == null) {
                    insertPlaceholder = new GenericRowData(inputFieldCount);
                    insertPlaceholder.setRowKind(RowKind.INSERT);
                }
                return insertPlaceholder;
            case UPDATE_AFTER:
                if (updateAfterPlaceholder == null) {
                    updateAfterPlaceholder = new GenericRowData(inputFieldCount);
                    updateAfterPlaceholder.setRowKind(RowKind.UPDATE_AFTER);
                }
                return updateAfterPlaceholder;
            case UPDATE_BEFORE:
                if (updateBeforePlaceholder == null) {
                    updateBeforePlaceholder = new GenericRowData(inputFieldCount);
                    updateBeforePlaceholder.setRowKind(RowKind.UPDATE_BEFORE);
                }
                return updateBeforePlaceholder;
            case DELETE:
                if (deletePlaceholder == null) {
                    deletePlaceholder = new GenericRowData(inputFieldCount);
                    deletePlaceholder.setRowKind(RowKind.DELETE);
                }
                return deletePlaceholder;
            default:
                final GenericRowData row = new GenericRowData(inputFieldCount);
                row.setRowKind(kind);
                return row;
        }
    }
}
