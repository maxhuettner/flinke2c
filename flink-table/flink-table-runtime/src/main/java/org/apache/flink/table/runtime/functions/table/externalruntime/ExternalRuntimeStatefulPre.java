package org.apache.flink.table.runtime.functions.table.externalruntime;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.BufferedInputStream;
import java.io.BufferedOutputStream;
import java.io.IOException;
import java.net.Socket;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.TimeUnit;

/**
 * The PRE side of a stateful external function (see {@link ExternalRuntimeStateProtocol}).
 *
 * <p>Every key group is owned by one runtime endpoint. A new owner gets {@code ADOPT}; the runtime asks POST for
 * the latest state and answers {@code RESUME(marker)}; PRE then replays the key group's rows after the marker
 * from its replay log and sends new rows directly. Until then new rows of the key group only go to the log. When
 * an endpoint fails, its key groups move to the live endpoints (or wait for one). At a checkpoint barrier PRE sends
 * {@code SNAPSHOT(checkpointId, marker)} to the owners; POST stores the {@code STATE} frames in its checkpoint, and
 * once the checkpoint completes PRE trims the logs up to its marker. Without checkpointing the logs are trimmed by
 * POST's ACKs instead, and a new owner starts from the initial state.
 *
 * <p>Planned migration (no replay): a runtime that connects takes key groups from the most loaded ones until the
 * loads differ by at most one, and a runtime that announces {@code LEAVING} (SIGTERM) hands all its key groups to the
 * others. The old owner gets {@code RELEASE(kg, m)} after the key group's last row, the new one {@code ADOPT(kg, m)};
 * the key group's new rows wait in the log until the new owner's {@code RESUME}.
 *
 * <p>Threads: the task thread calls every public method; one connector/sender thread and one reader thread per
 * endpoint report to it through an event queue. A connection carries an epoch: work for an older epoch is dropped.
 */
final class ExternalRuntimeStatefulPre {

    private static final Logger LOG = LoggerFactory.getLogger(ExternalRuntimeStatefulPre.class);

    private static final int SEND_QUEUE_CAPACITY = 256;
    private static final long LINGER_NANOS = 5_000_000L;
    private static final long WRITE_TIMEOUT_NANOS = 1_000_000_000L;
    private static final long WRITE_TIMEOUT_UNCONFIRMED_NANOS = 10_000_000_000L;
    private static final long WAIT_SLEEP_NANOS = 1_000_000L;

    /** Connection to the runtime, as seen by the endpoint threads. */
    interface Dialer {
        Socket dial(String host, int port) throws IOException;

        /** Writes the handshake on a fresh connection. */
        void handshake(BufferedOutputStream out) throws IOException;
    }

    private enum GroupState {
        UNASSIGNED,
        ADOPTING,
        ACTIVE
    }

    private final List<Endpoint> endpoints = new ArrayList<>();
    private final int keyGroups;
    private final boolean keyed;
    private final int batchRows;
    private final int bufferSize;
    private final long reconnectBackoffNanos;
    private final long stateTimeoutNanos;
    private final boolean checkpointing;
    private final Dialer dialer;

    private final ExternalRuntimeReplayLog[] logs;
    private final GroupState[] groupState;
    private final int[] owner;
    private final long[] ownerEpoch;

    private final ConcurrentLinkedQueue<Event> events = new ConcurrentLinkedQueue<>();
    /** Checkpoint id to the marker sent with its SNAPSHOT. */
    private final TreeMap<Long, Long> markers = new TreeMap<>();
    private volatile boolean running = true;
    private long highestAcked = -1L;
    private long lastRowId = -1L;
    private long ackTrimmedThrough = -1L;

    ExternalRuntimeStatefulPre(
            List<ExternalRuntimeTcpConfig.ExternalRuntimeEndpoint> runtimeEndpoints,
            ExternalRuntimeTcpConfig config,
            int batchRows,
            boolean checkpointing,
            Dialer dialer) {
        this.keyGroups = config.getKeyGroups();
        this.keyed = config.getStateMode() == ExternalRuntimeTcpConfig.StateMode.KEYED;
        this.batchRows = Math.max(1, batchRows);
        this.bufferSize = config.getBufferSize();
        this.reconnectBackoffNanos = Math.max(1L, config.getFailoverReconnectBackoffMs()) * 1_000_000L;
        this.stateTimeoutNanos = Math.max(1L, config.getStateTimeoutMs()) * 1_000_000L;
        this.checkpointing = checkpointing;
        this.dialer = dialer;
        this.logs = new ExternalRuntimeReplayLog[keyGroups];
        this.groupState = new GroupState[keyGroups];
        this.owner = new int[keyGroups];
        this.ownerEpoch = new long[keyGroups];
        for (int kg = 0; kg < keyGroups; kg++) {
            logs[kg] = new ExternalRuntimeReplayLog();
            groupState[kg] = GroupState.UNASSIGNED;
            owner[kg] = -1;
        }
        for (int i = 0; i < runtimeEndpoints.size(); i++) {
            endpoints.add(new Endpoint(i, runtimeEndpoints.get(i)));
        }
    }

    /** Connects to every endpoint once, spreads the key groups over the connected ones and starts the threads. */
    void open(long firstRowId) {
        lastRowId = firstRowId - 1L;
        ackTrimmedThrough = lastRowId;
        highestAcked = lastRowId;
        for (Endpoint ep : endpoints) {
            ep.tryConnect();
        }
        processEvents();
        for (Endpoint ep : endpoints) {
            ep.start();
        }
        int connected = 0;
        for (Endpoint ep : endpoints) {
            connected += ep.connection != null ? 1 : 0;
        }
        LOG.info(
                "Stateful external function: {} key group(s), {} of {} runtime(s) connected, checkpointing {}.",
                keyGroups,
                connected,
                endpoints.size(),
                checkpointing ? "on" : "off (state is not recoverable; logs trimmed by ACKs)");
    }

    // ------------------------------------------------------------------------------------------ task thread

    /** Logs one encoded row frame (length prefix included) and sends it if its key group is active. */
    void appendRow(byte[] frame, int len, long rowId, int keyGroup) {
        lastRowId = rowId;
        logs[keyGroup].append(frame, 0, len, rowId);
        if (groupState[keyGroup] == GroupState.ACTIVE) {
            final Endpoint ep = endpoints.get(owner[keyGroup]);
            if (ep.batchCount == 0) {
                ep.batchStartedAt = System.nanoTime();
                ep.batchEpoch = ownerEpoch[keyGroup];
            } else if (ep.batchEpoch != ownerEpoch[keyGroup]) {
                flush(ep);
                ep.batchStartedAt = System.nanoTime();
                ep.batchEpoch = ownerEpoch[keyGroup];
            }
            ep.appendToBatch(frame, len);
            if (ep.batchCount >= batchRows) {
                flush(ep);
            }
        }
    }

    /** Housekeeping between rows and on timer ticks: events, lingering batches, write timeouts, ACK trimming. */
    void tick() {
        processEvents();
        final long now = System.nanoTime();
        for (Endpoint ep : endpoints) {
            if (ep.batchCount > 0 && now - ep.batchStartedAt >= LINGER_NANOS) {
                flush(ep);
            }
            ep.checkWriteTimeout(now);
        }
        if (!checkpointing && highestAcked > ackTrimmedThrough) {
            for (ExternalRuntimeReplayLog log : logs) {
                log.trimThrough(highestAcked);
            }
            ackTrimmedThrough = highestAcked;
        }
    }

    void flushAll() {
        for (Endpoint ep : endpoints) {
            flush(ep);
        }
    }

    /**
     * Before the barrier of {@code checkpointId}: waits until every key group has a live owner, then asks the
     * owners for a snapshot at the last row before the barrier. Gives up waiting after the state timeout (POST
     * then declines the checkpoint) rather than failing the task.
     */
    void snapshot(long checkpointId) {
        flushAll();
        final long deadline = System.nanoTime() + stateTimeoutNanos;
        while (!allActive()) {
            if (System.nanoTime() >= deadline) {
                LOG.warn(
                        "Checkpoint {}: {} key group(s) still without a live runtime after {} ms; the checkpoint will be declined.",
                        checkpointId,
                        countNotActive(),
                        stateTimeoutNanos / 1_000_000L);
                break;
            }
            pause();
            tick();
        }
        final long marker = lastRowId;
        markers.put(checkpointId, marker);
        final byte[] frame = ExternalRuntimeStateProtocol.snapshotFrame(checkpointId, marker);
        final boolean[] sent = new boolean[endpoints.size()];
        for (int kg = 0; kg < keyGroups; kg++) {
            if (groupState[kg] != GroupState.ACTIVE || sent[owner[kg]]) {
                continue;
            }
            sent[owner[kg]] = true;
            enqueue(endpoints.get(owner[kg]), ownerEpoch[kg], frame);
        }
    }

    /** The state of {@code checkpointId} is durable: drops the logged rows it covers. */
    void checkpointComplete(long checkpointId) {
        final Map.Entry<Long, Long> entry = markers.floorEntry(checkpointId);
        if (entry == null) {
            return;
        }
        final long marker = entry.getValue();
        for (ExternalRuntimeReplayLog log : logs) {
            log.trimThrough(marker);
        }
        markers.headMap(checkpointId, true).clear();
    }

    /** End of input: waits until POST acknowledged every row; keeps failing over meanwhile. */
    void finish() {
        flushAll();
        long lastProgress = System.nanoTime();
        long lastSeen = highestAcked;
        while (highestAcked < lastRowId) {
            pause();
            tick();
            flushAll();
            final long now = System.nanoTime();
            if (highestAcked != lastSeen) {
                lastSeen = highestAcked;
                lastProgress = now;
            } else if (now - lastProgress >= stateTimeoutNanos) {
                LOG.warn(
                        "End of input: waiting for POST to acknowledge rows {}..{} ({} key group(s) without a live runtime).",
                        highestAcked + 1,
                        lastRowId,
                        countNotActive());
                lastProgress = now;
            }
        }
    }

    void close() {
        running = false;
        for (Endpoint ep : endpoints) {
            ep.stop();
        }
    }

    long loggedBytes() {
        long bytes = 0;
        for (ExternalRuntimeReplayLog log : logs) {
            bytes += log.bytes();
        }
        return bytes;
    }

    private boolean allActive() {
        return countNotActive() == 0;
    }

    private int countNotActive() {
        int n = 0;
        for (GroupState s : groupState) {
            n += s == GroupState.ACTIVE ? 0 : 1;
        }
        return n;
    }

    private void processEvents() {
        Event e;
        while ((e = events.poll()) != null) {
            final Endpoint ep = endpoints.get(e.endpoint);
            switch (e.kind) {
                case CONNECTED:
                    ep.leaving = false;
                    assignUnassigned();
                    rebalance();
                    break;
                case LEAVING:
                    onLeaving(ep, e.epoch);
                    break;
                case DISCONNECTED:
                    if (ep.batchEpoch == e.epoch) {
                        ep.batchCount = 0; // logged; replayed to the next owner
                        ep.batch.reset();
                    }
                    for (int kg = 0; kg < keyGroups; kg++) {
                        if (owner[kg] == e.endpoint && ownerEpoch[kg] == e.epoch) {
                            groupState[kg] = GroupState.UNASSIGNED;
                            owner[kg] = -1;
                        }
                    }
                    assignUnassigned();
                    break;
                case RESUME:
                    onResume(ep, e.epoch, e.keyGroup, e.marker);
                    break;
                case ACK:
                    if (e.marker > highestAcked) {
                        highestAcked = e.marker;
                    }
                    break;
                default:
                    break;
            }
        }
    }

    private void onResume(Endpoint ep, long epoch, int kg, long marker) {
        if (kg < 0 || kg >= keyGroups || owner[kg] != ep.index || ownerEpoch[kg] != epoch
                || groupState[kg] != GroupState.ADOPTING) {
            return; // stale: the key group moved on meanwhile
        }
        final ExternalRuntimeReplayLog log = logs[kg];
        if (marker < lastRowId && log.rows() > 0) {
            final List<byte[]> chunks = log.framesAfter(marker);
            flush(ep);
            for (byte[] chunk : chunks) {
                enqueue(ep, epoch, chunk);
            }
        }
        groupState[kg] = GroupState.ACTIVE;
        if (LOG.isDebugEnabled()) {
            LOG.debug("Key group {} resumed on runtime {} after row {}.", kg, ep.describe(), marker);
        }
        if (ep.leaving) {
            final Endpoint target = leastLoaded(ep);
            if (target != null) {
                migrate(kg, target);
            }
        } else {
            rebalance(); // a scale out that found only adopting key groups continues here
        }
    }

    /** The runtime is shutting down: move all its key groups to the other live runtimes. */
    private void onLeaving(Endpoint ep, long epoch) {
        final Connection c = ep.connection;
        if (c == null || c.epoch != epoch) {
            return;
        }
        ep.leaving = true;
        int moved = 0;
        for (int kg = 0; kg < keyGroups; kg++) {
            if (owner[kg] != ep.index || groupState[kg] != GroupState.ACTIVE) {
                continue; // ADOPTING ones move once resumed
            }
            final Endpoint target = leastLoaded(ep);
            if (target == null) {
                LOG.warn("Runtime {} is leaving, but no other runtime is connected; its key groups stay.", ep.describe());
                return;
            }
            migrate(kg, target);
            moved++;
        }
        LOG.info("Runtime {} is leaving: moving {} key group(s) away.", ep.describe(), moved);
    }

    /** Scale out: moves active key groups from the most to the least loaded runtime while they differ by two or more. */
    private void rebalance() {
        int moved = 0;
        while (true) {
            final int[] load = loads();
            Endpoint max = null;
            Endpoint min = null;
            for (Endpoint ep : endpoints) {
                if (ep.connection == null || ep.leaving) {
                    continue;
                }
                if (max == null || load[ep.index] > load[max.index]) {
                    max = ep;
                }
                if (min == null || load[ep.index] < load[min.index]) {
                    min = ep;
                }
            }
            if (max == null || load[max.index] - load[min.index] < 2) {
                break;
            }
            int candidate = -1;
            for (int kg = 0; kg < keyGroups && candidate < 0; kg++) {
                if (owner[kg] == max.index && groupState[kg] == GroupState.ACTIVE) {
                    candidate = kg;
                }
            }
            if (candidate < 0) {
                break; // its key groups are still being adopted: the next connect or resume retries
            }
            migrate(candidate, min);
            moved++;
        }
        if (moved > 0) {
            LOG.info("Rebalanced {} key group(s) after a runtime connected.", moved);
        }
    }

    /** Planned move of an active key group: RELEASE after its last sent row, ADOPT on the target. */
    private void migrate(int kg, Endpoint target) {
        final Connection tc = target.connection;
        if (tc == null || groupState[kg] != GroupState.ACTIVE) {
            return;
        }
        final Endpoint from = endpoints.get(owner[kg]);
        flush(from); // the key group's rows before the RELEASE
        final long marker = lastRowId;
        enqueue(from, ownerEpoch[kg], ExternalRuntimeStateProtocol.releaseFrame(kg, marker));
        owner[kg] = target.index;
        ownerEpoch[kg] = tc.epoch;
        groupState[kg] = GroupState.ADOPTING;
        enqueue(target, tc.epoch, ExternalRuntimeStateProtocol.adoptFrame(kg, marker));
        if (LOG.isDebugEnabled()) {
            LOG.debug("Key group {} moves from runtime {} to {} after row {}.", kg, from.describe(), target.describe(), marker);
        }
    }

    private int[] loads() {
        final int[] load = new int[endpoints.size()];
        for (int kg = 0; kg < keyGroups; kg++) {
            if (owner[kg] >= 0) {
                load[owner[kg]]++;
            }
        }
        return load;
    }

    /** The connected, not leaving runtime with the fewest key groups, other than {@code except}. */
    private Endpoint leastLoaded(Endpoint except) {
        final int[] load = loads();
        Endpoint best = null;
        for (Endpoint ep : endpoints) {
            if (ep == except || ep.connection == null || ep.leaving) {
                continue;
            }
            if (best == null || load[ep.index] < load[best.index]) {
                best = ep;
            }
        }
        return best;
    }

    /** Gives every unassigned key group to the connected endpoint with the fewest key groups. */
    private void assignUnassigned() {
        final List<Endpoint> live = new ArrayList<>();
        for (Endpoint ep : endpoints) {
            if (ep.connection != null && !ep.leaving) {
                live.add(ep);
            }
        }
        if (live.isEmpty()) {
            return;
        }
        final int[] load = new int[endpoints.size()];
        for (int kg = 0; kg < keyGroups; kg++) {
            if (owner[kg] >= 0) {
                load[owner[kg]]++;
            }
        }
        for (int kg = 0; kg < keyGroups; kg++) {
            if (groupState[kg] != GroupState.UNASSIGNED) {
                continue;
            }
            Endpoint best = live.get(0);
            for (Endpoint ep : live) {
                if (load[ep.index] < load[best.index]) {
                    best = ep;
                }
            }
            final Connection c = best.connection;
            if (c == null) {
                continue;
            }
            load[best.index]++;
            owner[kg] = best.index;
            ownerEpoch[kg] = c.epoch;
            groupState[kg] = GroupState.ADOPTING;
            enqueue(best, c.epoch, ExternalRuntimeStateProtocol.adoptFrame(kg, ExternalRuntimeStateProtocol.NO_MIN_MARKER));
        }
    }

    private void flush(Endpoint ep) {
        if (ep.batchCount == 0) {
            return;
        }
        final byte[] payload = Arrays.copyOf(ep.batch.buf, ep.batch.size);
        final long epoch = ep.batchEpoch;
        ep.batch.reset();
        ep.batchCount = 0;
        enqueue(ep, epoch, payload);
    }

    /** Queues bytes for one connection; waits while the queue is full unless the connection is gone. */
    private void enqueue(Endpoint ep, long epoch, byte[] bytes) {
        final Outgoing item = new Outgoing(epoch, bytes);
        try {
            while (!ep.queue.offer(item, 10L, TimeUnit.MILLISECONDS)) {
                final Connection c = ep.connection;
                if (!running || c == null || c.epoch != epoch) {
                    return; // the rows are in the log and follow the key group to its next owner
                }
                ep.checkWriteTimeout(System.nanoTime());
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }

    private static void pause() {
        try {
            TimeUnit.NANOSECONDS.sleep(WAIT_SLEEP_NANOS);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }

    // ------------------------------------------------------------------------------------------ endpoints

    private enum EventKind {
        CONNECTED,
        DISCONNECTED,
        RESUME,
        ACK,
        LEAVING
    }

    private static final class Event {
        final EventKind kind;
        final int endpoint;
        final long epoch;
        final int keyGroup;
        final long marker;

        Event(EventKind kind, int endpoint, long epoch, int keyGroup, long marker) {
            this.kind = kind;
            this.endpoint = endpoint;
            this.epoch = epoch;
            this.keyGroup = keyGroup;
            this.marker = marker;
        }
    }

    private static final class Outgoing {
        final long epoch;
        final byte[] bytes;

        Outgoing(long epoch, byte[] bytes) {
            this.epoch = epoch;
            this.bytes = bytes;
        }
    }

    private static final class Connection {
        final long epoch;
        final Socket socket;
        final BufferedInputStream in;
        final BufferedOutputStream out;
        volatile boolean confirmed;
        volatile long writeStartedAt;

        Connection(long epoch, Socket socket, BufferedInputStream in, BufferedOutputStream out) {
            this.epoch = epoch;
            this.socket = socket;
            this.in = in;
            this.out = out;
        }
    }

    private static final class ByteBuf {
        byte[] buf;
        int size;

        ByteBuf(int capacity) {
            buf = new byte[Math.max(64, capacity)];
        }

        void append(byte[] b, int len) {
            if (size + len > buf.length) {
                buf = Arrays.copyOf(buf, Math.max(buf.length * 2, size + len));
            }
            System.arraycopy(b, 0, buf, size, len);
            size += len;
        }

        void reset() {
            size = 0;
        }
    }

    private final class Endpoint {
        final int index;
        final ExternalRuntimeTcpConfig.ExternalRuntimeEndpoint address;
        final ArrayBlockingQueue<Outgoing> queue = new ArrayBlockingQueue<>(SEND_QUEUE_CAPACITY);
        volatile Connection connection;
        private long nextEpoch = 1L;
        private long nextDialAt;
        private Thread sender;
        private Thread reader;

        // task thread only
        /** Announced LEAVING on its current connection: gets no key groups (read by its threads for logging). */
        volatile boolean leaving;
        final ByteBuf batch;
        int batchCount;
        long batchStartedAt;
        long batchEpoch;

        Endpoint(int index, ExternalRuntimeTcpConfig.ExternalRuntimeEndpoint address) {
            this.index = index;
            this.address = address;
            this.batch = new ByteBuf(bufferSize);
        }

        String describe() {
            return address.getHost() + ':' + address.getSendPort();
        }

        void appendToBatch(byte[] frame, int len) {
            batch.append(frame, len);
            batchCount++;
        }

        void start() {
            sender = new Thread(this::runSender, "external-runtime-pre-stateful-send-" + index);
            sender.setDaemon(true);
            sender.start();
            reader = new Thread(this::runReader, "external-runtime-pre-stateful-read-" + index);
            reader.setDaemon(true);
            reader.start();
        }

        void stop() {
            if (sender != null) {
                sender.interrupt();
            }
            if (reader != null) {
                reader.interrupt();
            }
            synchronized (this) {
                final Connection c = connection;
                if (c != null) {
                    closeQuietly(c.socket);
                }
                connection = null;
            }
            join(sender);
            join(reader);
        }

        /** Dials if not connected and the backoff has passed; publishes CONNECTED. */
        synchronized boolean tryConnect() {
            if (connection != null) {
                return true;
            }
            final long now = System.nanoTime();
            if (now < nextDialAt) {
                return false;
            }
            Socket socket = null;
            try {
                socket = dialer.dial(address.getHost(), address.getSendPort());
                socket.setTcpNoDelay(true);
                final BufferedInputStream in = new BufferedInputStream(socket.getInputStream(), 64 * 1024);
                final BufferedOutputStream out = new BufferedOutputStream(socket.getOutputStream(), bufferSize);
                dialer.handshake(out);
                out.flush();
                final long epoch = nextEpoch++;
                queue.clear();
                connection = new Connection(epoch, socket, in, out);
                events.add(new Event(EventKind.CONNECTED, index, epoch, -1, 0L));
                notifyAll();
                LOG.info("Stateful external function connected to runtime {} (epoch {}).", describe(), epoch);
                return true;
            } catch (IOException e) {
                closeQuietly(socket);
                nextDialAt = now + reconnectBackoffNanos;
                LOG.warn("Could not connect to runtime {}; will retry: {}", describe(), e.toString());
                return false;
            }
        }

        /** Closes {@code c} if it is still the current connection; publishes DISCONNECTED. */
        synchronized void disconnect(Connection c, Throwable cause) {
            if (connection != c || c == null) {
                return;
            }
            connection = null;
            closeQuietly(c.socket);
            queue.clear();
            nextDialAt = System.nanoTime() + reconnectBackoffNanos;
            events.add(new Event(EventKind.DISCONNECTED, index, c.epoch, -1, 0L));
            if (running && leaving) {
                LOG.info("Runtime {} left (epoch {}) after announcing LEAVING.", describe(), c.epoch);
            } else if (running) {
                LOG.warn(
                        "Runtime {} failed (epoch {}); moving its key groups: {}",
                        describe(),
                        c.epoch,
                        cause == null ? "timeout" : cause.toString());
            }
        }

        void checkWriteTimeout(long now) {
            final Connection c = connection;
            if (c == null) {
                return;
            }
            final long started = c.writeStartedAt;
            final long limit = c.confirmed ? WRITE_TIMEOUT_NANOS : WRITE_TIMEOUT_UNCONFIRMED_NANOS;
            if (started > 0L && now - started >= limit) {
                disconnect(c, new IOException("write blocked for " + (now - started) / 1_000_000L + " ms"));
            }
        }

        private void runSender() {
            while (running) {
                final Connection c = connection;
                if (c == null) {
                    if (!tryConnect()) {
                        sleepMillis(2L);
                    }
                    continue;
                }
                final Outgoing item;
                try {
                    item = queue.poll(50L, TimeUnit.MILLISECONDS);
                } catch (InterruptedException e) {
                    continue;
                }
                if (item == null || item.epoch != c.epoch) {
                    continue;
                }
                try {
                    c.writeStartedAt = System.nanoTime();
                    c.out.write(item.bytes);
                    if (queue.isEmpty()) {
                        c.out.flush();
                    }
                } catch (IOException e) {
                    disconnect(c, e);
                } finally {
                    c.writeStartedAt = 0L;
                }
            }
        }

        private void runReader() {
            long lastEpoch = 0L;
            while (running) {
                final Connection c;
                synchronized (this) {
                    if (connection == null || connection.epoch == lastEpoch) {
                        try {
                            wait(20L);
                        } catch (InterruptedException e) {
                            continue;
                        }
                        continue;
                    }
                    c = connection;
                }
                lastEpoch = c.epoch;
                try {
                    while (running) {
                        final byte[] payload = readFrame(c.in);
                        final int op = ExternalRuntimeStateProtocol.op(payload);
                        if (op == ExternalRuntimeStateProtocol.OP_ACK && payload.length >= 12) {
                            c.confirmed = true;
                            events.add(new Event(
                                    EventKind.ACK, index, c.epoch, -1,
                                    ExternalRuntimeStateProtocol.getLong(payload, 4)));
                        } else if (op == ExternalRuntimeStateProtocol.OP_RESUME) {
                            c.confirmed = true;
                            final long[] r = ExternalRuntimeStateProtocol.decodeResume(payload);
                            events.add(new Event(EventKind.RESUME, index, c.epoch, (int) r[0], r[1]));
                        } else if (op == ExternalRuntimeStateProtocol.OP_LEAVING) {
                            events.add(new Event(EventKind.LEAVING, index, c.epoch, -1, 0L));
                        } else {
                            LOG.warn("Runtime {} sent unexpected frame op {} to PRE; ignored.", describe(), op);
                        }
                    }
                } catch (IOException e) {
                    disconnect(c, e);
                }
            }
        }
    }

    private static byte[] readFrame(BufferedInputStream in) throws IOException {
        final byte[] lenBytes = new byte[4];
        readFully(in, lenBytes, 4);
        final int len = ExternalRuntimeStateProtocol.getInt(lenBytes, 0);
        if (len < 4 || len > (64 << 20)) {
            throw new IOException("invalid frame length " + len + " from runtime");
        }
        final byte[] payload = new byte[len];
        readFully(in, payload, len);
        return payload;
    }

    private static void readFully(BufferedInputStream in, byte[] target, int length) throws IOException {
        int read = 0;
        while (read < length) {
            final int n = in.read(target, read, length - read);
            if (n < 0) {
                throw new IOException("runtime closed the connection");
            }
            read += n;
        }
    }

    private static void closeQuietly(Socket socket) {
        if (socket != null) {
            try {
                socket.close();
            } catch (IOException ignored) {
                // closing anyway
            }
        }
    }

    private static void sleepMillis(long ms) {
        try {
            Thread.sleep(ms);
        } catch (InterruptedException ignored) {
            // re-checked by the caller's loop
        }
    }

    private static void join(Thread t) {
        if (t == null) {
            return;
        }
        try {
            t.join(1000L);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }
}
