package io.streamplatform.client;

import io.streamplatform.protocol.ApiKey;
import io.streamplatform.protocol.ErrorCode;
import io.streamplatform.protocol.TopicPartition;
import io.streamplatform.protocol.metadata.BrokerNode;
import io.streamplatform.protocol.metadata.PartitionMeta;
import io.streamplatform.protocol.msg.Admin;
import io.streamplatform.protocol.msg.Fetch;
import io.streamplatform.protocol.msg.Group;
import io.streamplatform.protocol.record.RecordBatch;
import io.streamplatform.protocol.record.RecordView;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.TimeUnit;

/**
 * Group consumer. {@code subscribe()} + {@code poll()} drive the group protocol
 * from the polling thread (join / rejoin on rebalance), while a background
 * thread heartbeats the coordinator so the session stays alive between polls.
 * Offsets are committed explicitly with {@link #commitSync()}; combined with
 * commit-after-process this yields at-least-once consumption. {@code assign()}
 * bypasses the group protocol for manual replay (e.g. from a chosen offset).
 *
 * <p>Not thread-safe: poll/commit/seek belong to one thread, like Kafka's consumer.
 */
public final class StreamConsumer extends ClientBase {

    private static final Logger log = LoggerFactory.getLogger(StreamConsumer.class);

    private final ConsumerConfig config;
    private final Map<TopicPartition, Long> positions = new ConcurrentHashMap<>();
    private final Thread heartbeatThread;
    private volatile List<String> subscribedTopics = List.of();
    private volatile List<TopicPartition> assignment = List.of();
    private volatile String memberId = "";
    private volatile int generation = -1;
    private volatile boolean rejoinNeeded;
    private volatile boolean manualAssignment;
    private volatile boolean closed;

    public StreamConsumer(ConsumerConfig config) {
        super("stream-consumer", config.bootstrap(), 1);
        this.config = config;
        this.heartbeatThread = new Thread(this::heartbeatLoop, "stream-consumer-heartbeat");
        this.heartbeatThread.setDaemon(true);
        this.heartbeatThread.start();
    }

    public void subscribe(List<String> topics) {
        this.subscribedTopics = List.copyOf(topics);
        this.manualAssignment = false;
        this.rejoinNeeded = true;
    }

    /** Manual assignment: no group membership, caller controls offsets via seek(). */
    public void assign(List<TopicPartition> partitions) {
        this.assignment = List.copyOf(partitions);
        this.manualAssignment = true;
        this.rejoinNeeded = false;
    }

    public List<TopicPartition> assignment() {
        return assignment;
    }

    public void seek(TopicPartition tp, long offset) {
        positions.put(tp, offset);
    }

    public long position(TopicPartition tp) {
        return positions.getOrDefault(tp, -1L);
    }

    // ------------------------------------------------------------------
    // Group membership.
    // ------------------------------------------------------------------

    private BrokerNode findCoordinator() {
        for (int attempt = 0; attempt < 30 && !closed; attempt++) {
            List<PartitionMeta> offsetParts = metadata().topics().get("__offsets");
            if (offsetParts != null && !offsetParts.isEmpty()) {
                int partition = (config.groupId().hashCode() & 0x7fffffff) % offsetParts.size();
                var leader = metadata().leaderOf(new TopicPartition("__offsets", partition));
                if (leader.isPresent()) return leader.get();
            }
            refreshMetadata();
            sleepQuietly(150);
        }
        return null;
    }

    private void ensureJoined() {
        if (manualAssignment || (!rejoinNeeded && generation >= 0)) return;
        while (!closed) {
            BrokerNode coordinator = findCoordinator();
            if (coordinator == null) {
                throw new IllegalStateException("No group coordinator reachable");
            }
            try {
                Group.JoinResponse response = (Group.JoinResponse) sendTo(coordinator, ApiKey.JOIN_GROUP,
                        new Group.JoinRequest(config.groupId(), memberId, config.sessionTimeoutMs(),
                                config.rebalanceTimeoutMs(), subscribedTopics),
                        config.rebalanceTimeoutMs() + 5000L).join();
                switch (response.error()) {
                    case NONE -> {
                        memberId = response.memberId();
                        generation = response.generation();
                        assignment = response.assignment();
                        initPositions(coordinator);
                        rejoinNeeded = false;
                        log.info("Joined group {} generation {} with {} partition(s)",
                                config.groupId(), generation, assignment.size());
                        return;
                    }
                    case UNKNOWN_MEMBER -> memberId = "";
                    case NOT_COORDINATOR, REBALANCE_IN_PROGRESS -> refreshMetadata();
                    default -> throw new IllegalStateException("Join failed: " + response.error());
                }
            } catch (Exception e) {
                if (closed) return;
                log.debug("Join attempt failed: {}", e.toString());
                refreshMetadata();
                sleepQuietly(200);
            }
        }
    }

    /** Starts from the committed offset, falling back to earliest/latest. */
    private void initPositions(BrokerNode coordinator) {
        Map<TopicPartition, Long> committed = new HashMap<>();
        try {
            Group.OffsetFetchResponse response = (Group.OffsetFetchResponse) sendTo(coordinator,
                    ApiKey.OFFSET_FETCH,
                    new Group.OffsetFetchRequest(config.groupId(), subscribedTopics), 3000).join();
            if (response.error() == ErrorCode.NONE) {
                response.offsets().forEach(e -> committed.put(e.tp(), e.offset()));
            }
        } catch (Exception e) {
            log.debug("Offset fetch failed: {}", e.toString());
        }
        for (TopicPartition tp : assignment) {
            Long offset = committed.get(tp);
            if (offset == null) {
                offset = listOffset(tp, config.fromEarliest() ? Admin.LIST_EARLIEST : Admin.LIST_LATEST);
            }
            positions.put(tp, Math.max(0, offset));
        }
    }

    private long listOffset(TopicPartition tp, long type) {
        for (int attempt = 0; attempt < 20 && !closed; attempt++) {
            var leader = leaderFor(tp);
            if (leader.isPresent()) {
                try {
                    Admin.ListOffsetsResponse response = (Admin.ListOffsetsResponse) sendTo(leader.get(),
                            ApiKey.LIST_OFFSETS, new Admin.ListOffsetsRequest(tp, type), 2000).join();
                    if (response.error() == ErrorCode.NONE) return response.offset();
                } catch (Exception ignored) {
                    // Retry below.
                }
            }
            refreshMetadata();
            sleepQuietly(100);
        }
        return 0;
    }

    private void heartbeatLoop() {
        while (!closed) {
            sleepQuietly(config.heartbeatIntervalMs());
            if (manualAssignment || rejoinNeeded || generation < 0 || subscribedTopics.isEmpty()) continue;
            BrokerNode coordinator = findCoordinator();
            if (coordinator == null) continue;
            try {
                Group.HeartbeatResponse response = (Group.HeartbeatResponse) sendTo(coordinator,
                        ApiKey.HEARTBEAT,
                        new Group.HeartbeatRequest(config.groupId(), memberId, generation), 2000).join();
                switch (response.error()) {
                    case REBALANCE_IN_PROGRESS, ILLEGAL_GENERATION -> rejoinNeeded = true;
                    case UNKNOWN_MEMBER -> {
                        memberId = "";
                        rejoinNeeded = true;
                    }
                    case NOT_COORDINATOR -> refreshMetadata();
                    default -> {}
                }
            } catch (Exception e) {
                log.debug("Heartbeat failed: {}", e.toString());
            }
        }
    }

    // ------------------------------------------------------------------
    // Fetching.
    // ------------------------------------------------------------------

    public List<ConsumerRecord> poll(long timeoutMs) {
        ensureJoined();
        List<TopicPartition> assigned = assignment;
        if (assigned.isEmpty()) {
            sleepQuietly(Math.min(timeoutMs, 50));
            return List.of();
        }
        Map<BrokerNode, List<Fetch.PartitionFetch>> perLeader = new HashMap<>();
        for (TopicPartition tp : assigned) {
            Long position = positions.get(tp);
            if (position == null) continue;
            leaderFor(tp).ifPresent(leader -> perLeader
                    .computeIfAbsent(leader, l -> new ArrayList<>())
                    .add(new Fetch.PartitionFetch(tp, position, -1, config.fetchMaxBytesPerPartition())));
        }
        if (perLeader.isEmpty()) {
            refreshMetadata();
            sleepQuietly(Math.min(timeoutMs, 100));
            return List.of();
        }
        List<CompletableFuture<Fetch.Response>> futures = new ArrayList<>();
        for (Map.Entry<BrokerNode, List<Fetch.PartitionFetch>> e : perLeader.entrySet()) {
            Fetch.Request request = new Fetch.Request(Fetch.CONSUMER_REPLICA_ID,
                    (int) Math.min(timeoutMs, config.fetchMaxWaitMs()), 1, e.getValue());
            futures.add(sendTo(e.getKey(), ApiKey.FETCH, request, timeoutMs + 2000)
                    .thenApply(r -> (Fetch.Response) r));
        }
        try {
            CompletableFuture.allOf(futures.toArray(CompletableFuture[]::new))
                    .get(timeoutMs + 2000, TimeUnit.MILLISECONDS);
        } catch (Exception ignored) {
            // Collect whatever completed.
        }
        List<ConsumerRecord> records = new ArrayList<>();
        boolean sawError = false;
        for (CompletableFuture<Fetch.Response> future : futures) {
            if (!future.isDone() || future.isCompletedExceptionally()) {
                sawError = true;
                continue;
            }
            for (Fetch.PartitionData data : future.join().partitions()) {
                sawError |= !handlePartitionData(data, records);
            }
        }
        if (sawError) {
            refreshMetadata();
        }
        return records;
    }

    /** Returns false if the partition needs a metadata refresh. */
    private boolean handlePartitionData(Fetch.PartitionData data, List<ConsumerRecord> out) {
        TopicPartition tp = data.tp();
        switch (data.error()) {
            case NONE -> {
                if (data.batches() == null || data.batches().length == 0) return true;
                long position = positions.getOrDefault(tp, 0L);
                ByteBuffer buf = ByteBuffer.wrap(data.batches());
                long newPosition = position;
                for (int pos : RecordBatch.validBatchPositions(buf)) {
                    for (RecordView record : RecordBatch.records(buf, pos)) {
                        if (record.offset() < position) continue; // Batch tail below our position.
                        out.add(new ConsumerRecord(tp.topic(), tp.partition(), record.offset(),
                                record.timestampMs(), record.key(), record.value()));
                        newPosition = record.offset() + 1;
                    }
                }
                positions.put(tp, newPosition);
                return true;
            }
            case OFFSET_OUT_OF_RANGE -> {
                long reset = data.logStartOffset() >= 0 ? data.logStartOffset()
                        : listOffset(tp, Admin.LIST_EARLIEST);
                log.warn("Position for {} out of range; resetting to {}", tp, reset);
                positions.put(tp, reset);
                return true;
            }
            default -> {
                return false;
            }
        }
    }

    // ------------------------------------------------------------------
    // Offsets.
    // ------------------------------------------------------------------

    /** Commits current positions; returns false if the commit must be retried after a rejoin. */
    public boolean commitSync() {
        List<TopicPartition> assigned = assignment;
        if (assigned.isEmpty()) return true;
        List<Group.OffsetEntry> entries = new ArrayList<>();
        for (TopicPartition tp : assigned) {
            Long position = positions.get(tp);
            if (position != null) entries.add(new Group.OffsetEntry(tp, position));
        }
        if (entries.isEmpty()) return true;
        for (int attempt = 0; attempt < 5 && !closed; attempt++) {
            BrokerNode coordinator = findCoordinator();
            if (coordinator == null) return false;
            try {
                Group.OffsetCommitResponse response = (Group.OffsetCommitResponse) sendTo(coordinator,
                        ApiKey.OFFSET_COMMIT,
                        new Group.OffsetCommitRequest(config.groupId(),
                                manualAssignment ? -1 : generation,
                                manualAssignment ? "" : memberId, entries),
                        8000).join();
                switch (response.error()) {
                    case NONE -> {
                        return true;
                    }
                    case NOT_COORDINATOR -> refreshMetadata();
                    case ILLEGAL_GENERATION, UNKNOWN_MEMBER, REBALANCE_IN_PROGRESS -> {
                        rejoinNeeded = true;
                        return false;
                    }
                    default -> sleepQuietly(200);
                }
            } catch (Exception e) {
                log.debug("Commit failed: {}", e.toString());
                refreshMetadata();
                sleepQuietly(200);
            }
        }
        return false;
    }

    private void sleepQuietly(long ms) {
        try {
            TimeUnit.MILLISECONDS.sleep(ms);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }

    @Override
    public void close() {
        closed = true;
        if (!manualAssignment && generation >= 0) {
            BrokerNode coordinator = findCoordinatorOnce();
            if (coordinator != null) {
                try {
                    sendTo(coordinator, ApiKey.LEAVE_GROUP,
                            new Group.LeaveRequest(config.groupId(), memberId), 1000).join();
                } catch (Exception ignored) {
                    // Session timeout will clean us up.
                }
            }
        }
        super.close();
    }

    private BrokerNode findCoordinatorOnce() {
        List<PartitionMeta> offsetParts = metadata().topics().get("__offsets");
        if (offsetParts == null || offsetParts.isEmpty()) return null;
        int partition = (config.groupId().hashCode() & 0x7fffffff) % offsetParts.size();
        return metadata().leaderOf(new TopicPartition("__offsets", partition)).orElse(null);
    }
}
