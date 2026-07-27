package io.streamplatform.broker.group;

import io.streamplatform.broker.BrokerConfig;
import io.streamplatform.broker.BrokerMetrics;
import io.streamplatform.broker.replication.ReplicaManager;
import io.streamplatform.broker.storage.LogManager;
import io.streamplatform.broker.storage.PartitionLog;
import io.streamplatform.protocol.Buffers;
import io.streamplatform.protocol.ErrorCode;
import io.streamplatform.protocol.TopicPartition;
import io.streamplatform.protocol.metadata.ClusterMetadata;
import io.streamplatform.protocol.msg.Group;
import io.streamplatform.protocol.msg.Produce;
import io.streamplatform.protocol.record.RecordBatch;
import io.streamplatform.protocol.record.RecordBatchBuilder;
import io.streamplatform.protocol.record.RecordView;
import io.netty.buffer.ByteBuf;
import io.netty.buffer.Unpooled;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * Server-side consumer-group coordination. The coordinator for a group is the
 * current leader of the internal {@code __offsets} partition the group hashes
 * to, so coordination fails over with partition leadership. Committed offsets
 * are records in that replicated partition (quorum-acked before the commit is
 * acknowledged) and are rebuilt by replaying it on leadership change; group
 * membership is soft state that members re-establish by rejoining.
 *
 * <p>Rebalancing is coordinator-driven: JoinGroup parks until every known
 * member has rejoined (or the rebalance times out, dropping stragglers), then
 * returns each member's range assignment with a bumped generation. Members
 * learn a rebalance has started via REBALANCE_IN_PROGRESS heartbeat responses.
 */
public final class GroupCoordinator implements AutoCloseable {

    private static final Logger log = LoggerFactory.getLogger(GroupCoordinator.class);
    private static final long COMMIT_TIMEOUT_MS = 5000;

    private enum Status { EMPTY, REBALANCING, STABLE }

    private static final class Member {
        final String id;
        volatile List<String> topics;
        volatile long lastHeartbeatNanos;
        volatile int sessionTimeoutMs;

        Member(String id, List<String> topics, int sessionTimeoutMs) {
            this.id = id;
            this.topics = topics;
            this.sessionTimeoutMs = sessionTimeoutMs;
            this.lastHeartbeatNanos = System.nanoTime();
        }
    }

    private static final class GroupState {
        final String name;
        final Map<String, Member> members = new HashMap<>();
        final Map<String, CompletableFuture<Group.JoinResponse>> pendingJoins = new HashMap<>();
        final Set<String> rejoined = new HashSet<>();
        Status status = Status.EMPTY;
        int generation;
        long rebalanceDeadlineNanos;
        int rebalanceTimeoutMs = 10_000;

        GroupState(String name) {
            this.name = name;
        }
    }

    private final BrokerConfig config;
    private final ReplicaManager replicaManager;
    private final LogManager logManager;
    private final BrokerMetrics metrics;
    private final Map<String, GroupState> groups = new ConcurrentHashMap<>();
    private final Map<String, Map<TopicPartition, Long>> committedOffsets = new ConcurrentHashMap<>();
    private final Set<Integer> ledOffsetsPartitions = ConcurrentHashMap.newKeySet();
    private final AtomicInteger memberCounter = new AtomicInteger();
    private final ScheduledExecutorService scheduler;
    private volatile ClusterMetadata metadata = ClusterMetadata.EMPTY;

    public GroupCoordinator(BrokerConfig config, ReplicaManager replicaManager, LogManager logManager,
                            BrokerMetrics metrics) {
        this.config = config;
        this.replicaManager = replicaManager;
        this.logManager = logManager;
        this.metrics = metrics;
        this.scheduler = Executors.newSingleThreadScheduledExecutor(r -> {
            Thread t = new Thread(r, "group-coordinator-" + config.brokerId());
            t.setDaemon(true);
            return t;
        });
        scheduler.scheduleWithFixedDelay(this::sweep, 100, 100, TimeUnit.MILLISECONDS);
    }

    private int partitionFor(String group) {
        return (group.hashCode() & 0x7fffffff) % config.offsetsPartitions();
    }

    private boolean isCoordinator(String group) {
        return ledOffsetsPartitions.contains(partitionFor(group));
    }

    public void onMetadata(ClusterMetadata snapshot) {
        this.metadata = snapshot;
        for (int p = 0; p < config.offsetsPartitions(); p++) {
            TopicPartition tp = new TopicPartition(BrokerConfig.OFFSETS_TOPIC, p);
            boolean leadNow = replicaManager.isLeader(tp);
            boolean ledBefore = ledOffsetsPartitions.contains(p);
            if (leadNow && !ledBefore) {
                loadOffsets(p);
                ledOffsetsPartitions.add(p);
                log.info("Became group coordinator for __offsets partition {}", p);
            } else if (!leadNow && ledBefore) {
                ledOffsetsPartitions.remove(p);
                dropGroupsFor(p);
                log.info("Ceded group coordination for __offsets partition {}", p);
            }
        }
    }

    /** Replays the offsets partition to rebuild the committed-offset table. */
    private void loadOffsets(int partition) {
        TopicPartition tp = new TopicPartition(BrokerConfig.OFFSETS_TOPIC, partition);
        PartitionLog plog = logManager.getOrCreate(tp);
        long offset = plog.logStartOffset();
        int loaded = 0;
        while (offset < plog.logEndOffset()) {
            PartitionLog.ReadResult read = plog.read(offset, 1024 * 1024, plog.logEndOffset());
            if (read.error() != ErrorCode.NONE || read.batches() == null) break;
            ByteBuffer buf = ByteBuffer.wrap(read.batches());
            List<Integer> positions = RecordBatch.validBatchPositions(buf);
            if (positions.isEmpty()) break;
            for (int pos : positions) {
                for (RecordView record : RecordBatch.records(buf, pos)) {
                    applyOffsetRecord(record);
                    loaded++;
                }
                offset = RecordBatch.lastOffset(buf, pos) + 1;
            }
        }
        log.info("Rebuilt offset table for __offsets-{}: {} commit record(s)", partition, loaded);
    }

    private void dropGroupsFor(int partition) {
        groups.keySet().removeIf(g -> partitionFor(g) == partition);
        committedOffsets.keySet().removeIf(g -> partitionFor(g) == partition);
    }

    private void applyOffsetRecord(RecordView record) {
        ByteBuf key = Unpooled.wrappedBuffer(record.key());
        String group = Buffers.readString(key);
        String topic = Buffers.readString(key);
        int partition = key.readInt();
        long offset = Unpooled.wrappedBuffer(record.value()).readLong();
        committedOffsets.computeIfAbsent(group, g -> new ConcurrentHashMap<>())
                .put(new TopicPartition(topic, partition), offset);
    }

    // ------------------------------------------------------------------
    // Join / heartbeat / leave.
    // ------------------------------------------------------------------

    public CompletableFuture<Group.JoinResponse> handleJoin(Group.JoinRequest request) {
        if (!isCoordinator(request.group())) {
            return CompletableFuture.completedFuture(
                    new Group.JoinResponse(ErrorCode.NOT_COORDINATOR, -1, request.memberId(), List.of()));
        }
        GroupState group = groups.computeIfAbsent(request.group(), GroupState::new);
        synchronized (group) {
            String memberId = request.memberId();
            if (memberId == null || memberId.isEmpty()) {
                memberId = request.group() + "-" + config.brokerId() + "-" + memberCounter.incrementAndGet();
                group.members.put(memberId, new Member(memberId, request.topics(), request.sessionTimeoutMs()));
            } else {
                Member existing = group.members.get(memberId);
                if (existing == null) {
                    return CompletableFuture.completedFuture(
                            new Group.JoinResponse(ErrorCode.UNKNOWN_MEMBER, -1, memberId, List.of()));
                }
                existing.topics = request.topics();
                existing.sessionTimeoutMs = request.sessionTimeoutMs();
                existing.lastHeartbeatNanos = System.nanoTime();
            }
            group.rebalanceTimeoutMs = Math.max(group.rebalanceTimeoutMs, request.rebalanceTimeoutMs());
            if (group.status != Status.REBALANCING) {
                group.status = Status.REBALANCING;
                group.rebalanceDeadlineNanos =
                        System.nanoTime() + group.rebalanceTimeoutMs * 1_000_000L;
            }
            CompletableFuture<Group.JoinResponse> future = new CompletableFuture<>();
            group.rejoined.add(memberId);
            group.pendingJoins.put(memberId, future);
            maybeCompleteRebalance(group);
            return future;
        }
    }

    private void maybeCompleteRebalance(GroupState group) {
        if (group.status != Status.REBALANCING) return;
        boolean everyoneRejoined = group.rejoined.containsAll(group.members.keySet());
        boolean expired = System.nanoTime() > group.rebalanceDeadlineNanos;
        if (!everyoneRejoined && !expired) return;
        if (expired) {
            group.members.keySet().removeIf(m -> !group.rejoined.contains(m));
        }
        group.generation++;
        Map<String, List<TopicPartition>> assignment = assignRange(group);
        group.status = group.members.isEmpty() ? Status.EMPTY : Status.STABLE;
        for (Map.Entry<String, CompletableFuture<Group.JoinResponse>> e : group.pendingJoins.entrySet()) {
            e.getValue().complete(new Group.JoinResponse(ErrorCode.NONE, group.generation, e.getKey(),
                    assignment.getOrDefault(e.getKey(), List.of())));
        }
        group.pendingJoins.clear();
        group.rejoined.clear();
        metrics.groupMembers.labels(group.name).set(group.members.size());
        log.info("Group {} rebalanced: generation {}, {} member(s)", group.name, group.generation,
                group.members.size());
    }

    private Map<String, List<TopicPartition>> assignRange(GroupState group) {
        Map<String, List<String>> subscriptions = new HashMap<>();
        group.members.values().forEach(m -> subscriptions.put(m.id, m.topics));
        Map<String, Integer> partitionCounts = new HashMap<>();
        metadata.topics().forEach((topic, parts) -> partitionCounts.put(topic, parts.size()));
        return RangeAssignor.assign(subscriptions, partitionCounts);
    }

    public Group.HeartbeatResponse handleHeartbeat(Group.HeartbeatRequest request) {
        if (!isCoordinator(request.group())) {
            return new Group.HeartbeatResponse(ErrorCode.NOT_COORDINATOR);
        }
        GroupState group = groups.get(request.group());
        if (group == null) return new Group.HeartbeatResponse(ErrorCode.UNKNOWN_MEMBER);
        synchronized (group) {
            Member member = group.members.get(request.memberId());
            if (member == null) return new Group.HeartbeatResponse(ErrorCode.UNKNOWN_MEMBER);
            member.lastHeartbeatNanos = System.nanoTime();
            if (group.status == Status.REBALANCING) {
                return new Group.HeartbeatResponse(ErrorCode.REBALANCE_IN_PROGRESS);
            }
            if (request.generation() != group.generation) {
                return new Group.HeartbeatResponse(ErrorCode.ILLEGAL_GENERATION);
            }
            return new Group.HeartbeatResponse(ErrorCode.NONE);
        }
    }

    public Group.LeaveResponse handleLeave(Group.LeaveRequest request) {
        if (!isCoordinator(request.group())) {
            return new Group.LeaveResponse(ErrorCode.NOT_COORDINATOR);
        }
        GroupState group = groups.get(request.group());
        if (group != null) {
            synchronized (group) {
                if (group.members.remove(request.memberId()) != null) {
                    startRebalance(group);
                }
            }
        }
        return new Group.LeaveResponse(ErrorCode.NONE);
    }

    private void startRebalance(GroupState group) {
        if (group.members.isEmpty()) {
            group.status = Status.EMPTY;
            metrics.groupMembers.labels(group.name).set(0);
            return;
        }
        if (group.status != Status.REBALANCING) {
            group.status = Status.REBALANCING;
            group.rebalanceDeadlineNanos = System.nanoTime() + group.rebalanceTimeoutMs * 1_000_000L;
        }
        maybeCompleteRebalance(group);
    }

    private void sweep() {
        long now = System.nanoTime();
        for (GroupState group : groups.values()) {
            synchronized (group) {
                boolean removed = group.members.values().removeIf(
                        m -> now - m.lastHeartbeatNanos > m.sessionTimeoutMs * 1_000_000L);
                if (removed) {
                    log.info("Expired member(s) from group {}", group.name);
                    startRebalance(group);
                } else if (group.status == Status.REBALANCING) {
                    maybeCompleteRebalance(group);
                }
            }
        }
        refreshLagGauges();
    }

    // ------------------------------------------------------------------
    // Offsets.
    // ------------------------------------------------------------------

    public CompletableFuture<Group.OffsetCommitResponse> handleOffsetCommit(Group.OffsetCommitRequest request) {
        if (!isCoordinator(request.group())) {
            return CompletableFuture.completedFuture(new Group.OffsetCommitResponse(ErrorCode.NOT_COORDINATOR));
        }
        if (request.generation() >= 0) {
            GroupState group = groups.get(request.group());
            if (group == null) {
                return CompletableFuture.completedFuture(new Group.OffsetCommitResponse(ErrorCode.UNKNOWN_MEMBER));
            }
            synchronized (group) {
                if (!group.members.containsKey(request.memberId())) {
                    return CompletableFuture.completedFuture(
                            new Group.OffsetCommitResponse(ErrorCode.UNKNOWN_MEMBER));
                }
                if (request.generation() != group.generation) {
                    return CompletableFuture.completedFuture(
                            new Group.OffsetCommitResponse(ErrorCode.ILLEGAL_GENERATION));
                }
            }
        }
        RecordBatchBuilder builder = new RecordBatchBuilder();
        for (Group.OffsetEntry entry : request.offsets()) {
            ByteBuf key = Unpooled.buffer(64);
            Buffers.writeString(key, request.group());
            Buffers.writeString(key, entry.tp().topic());
            key.writeInt(entry.tp().partition());
            byte[] keyBytes = new byte[key.readableBytes()];
            key.readBytes(keyBytes);
            key.release();
            ByteBuf value = Unpooled.buffer(8);
            value.writeLong(entry.offset());
            byte[] valueBytes = new byte[8];
            value.readBytes(valueBytes);
            value.release();
            builder.append(keyBytes, valueBytes);
        }
        byte[] batch = builder.build(System.currentTimeMillis());
        int offsetsPartition = partitionFor(request.group());
        return replicaManager
                .appendToLeader(BrokerConfig.OFFSETS_TOPIC, offsetsPartition, batch, Produce.ACKS_QUORUM,
                        (int) COMMIT_TIMEOUT_MS)
                .thenApply(result -> {
                    if (result.error() != ErrorCode.NONE) {
                        ErrorCode mapped = result.error() == ErrorCode.NOT_LEADER
                                ? ErrorCode.NOT_COORDINATOR : result.error();
                        return new Group.OffsetCommitResponse(mapped);
                    }
                    Map<TopicPartition, Long> table =
                            committedOffsets.computeIfAbsent(request.group(), g -> new ConcurrentHashMap<>());
                    for (Group.OffsetEntry entry : request.offsets()) {
                        table.merge(entry.tp(), entry.offset(), Math::max);
                    }
                    return new Group.OffsetCommitResponse(ErrorCode.NONE);
                });
    }

    public Group.OffsetFetchResponse handleOffsetFetch(Group.OffsetFetchRequest request) {
        if (!isCoordinator(request.group())) {
            return new Group.OffsetFetchResponse(ErrorCode.NOT_COORDINATOR, List.of());
        }
        Map<TopicPartition, Long> table = committedOffsets.getOrDefault(request.group(), Map.of());
        List<Group.OffsetEntry> out = new ArrayList<>();
        for (Map.Entry<TopicPartition, Long> e : new TreeMap<>(table).entrySet()) {
            if (request.topics().isEmpty() || request.topics().contains(e.getKey().topic())) {
                out.add(new Group.OffsetEntry(e.getKey(), e.getValue()));
            }
        }
        return new Group.OffsetFetchResponse(ErrorCode.NONE, out);
    }

    private void refreshLagGauges() {
        committedOffsets.forEach((group, table) -> table.forEach((tp, committed) -> {
            PartitionLog plog = replicaManager.isLeader(tp) ? replicaManager.logOf(tp) : null;
            if (plog != null) {
                metrics.consumerLag.labels(group, tp.topic(), Integer.toString(tp.partition()))
                        .set(Math.max(0, plog.highWatermark() - committed));
            }
        }));
    }

    @Override
    public void close() {
        scheduler.shutdownNow();
    }
}
