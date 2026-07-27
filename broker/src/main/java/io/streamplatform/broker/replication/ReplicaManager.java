package io.streamplatform.broker.replication;

import io.streamplatform.broker.BrokerConfig;
import io.streamplatform.broker.BrokerMetrics;
import io.streamplatform.broker.cluster.PeerChannels;
import io.streamplatform.broker.storage.CorruptBatchException;
import io.streamplatform.broker.storage.LogManager;
import io.streamplatform.broker.storage.PartitionLog;
import io.streamplatform.protocol.ErrorCode;
import io.streamplatform.protocol.TopicPartition;
import io.streamplatform.protocol.metadata.ClusterMetadata;
import io.streamplatform.protocol.metadata.PartitionMeta;
import io.streamplatform.protocol.msg.Fetch;
import io.streamplatform.protocol.msg.Produce;
import io.streamplatform.protocol.record.RecordBatch;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;

/**
 * Hosts every replica on this broker and implements both sides of replication.
 *
 * <p>As <b>leader</b> of a partition it appends producer batches, tracks each
 * follower's log end offset (learned from the offsets they fetch at), and
 * advances the high watermark to the offset that a majority of the replica set
 * has persisted — only then are quorum produces acknowledged and records made
 * visible to consumers. As <b>follower</b> it runs pull-based fetch loops
 * against partition leaders, appending their batches verbatim and truncating
 * its log when an epoch check shows divergence after a failover.
 */
public final class ReplicaManager implements AutoCloseable {

    private static final Logger log = LoggerFactory.getLogger(ReplicaManager.class);

    private final BrokerConfig config;
    private final LogManager logManager;
    private final PeerChannels peers;
    private final BrokerMetrics metrics;
    private final Map<TopicPartition, PartitionState> partitions = new ConcurrentHashMap<>();
    private final Map<Integer, ReplicaFetcher> fetchers = new ConcurrentHashMap<>();
    private final ProducePurgatory producePurgatory = new ProducePurgatory();
    private final FetchPurgatory fetchPurgatory;
    private final ScheduledExecutorService scheduler;
    private final List<Runnable> hwListeners = new java.util.concurrent.CopyOnWriteArrayList<>();
    private volatile java.util.function.BooleanSupplier leaseCheck = () -> true;

    private static final class PartitionState {
        final TopicPartition tp;
        final PartitionLog log;
        volatile int leaderEpoch = -1;
        volatile int leaderId = -1;
        volatile LeaderState leaderState; // Non-null iff this broker leads the partition.

        PartitionState(TopicPartition tp, PartitionLog log) {
            this.tp = tp;
            this.log = log;
        }
    }

    private static final class LeaderState {
        final List<Integer> replicas;
        final Map<Integer, Long> followerEndOffsets = new ConcurrentHashMap<>();

        LeaderState(List<Integer> replicas) {
            this.replicas = replicas;
        }
    }

    public ReplicaManager(BrokerConfig config, LogManager logManager, PeerChannels peers, BrokerMetrics metrics) {
        this.config = config;
        this.logManager = logManager;
        this.peers = peers;
        this.metrics = metrics;
        this.scheduler = Executors.newSingleThreadScheduledExecutor(r -> {
            Thread t = new Thread(r, "replica-manager-timer-" + config.brokerId());
            t.setDaemon(true);
            return t;
        });
        this.fetchPurgatory = new FetchPurgatory(scheduler);
        scheduler.scheduleWithFixedDelay(producePurgatory::expire, 50, 50, TimeUnit.MILLISECONDS);
        scheduler.scheduleWithFixedDelay(this::refreshGauges, 1000, 1000, TimeUnit.MILLISECONDS);
    }

    /** Registers a callback run whenever any high watermark advances (used by the coordinator). */
    public void addHighWatermarkListener(Runnable listener) {
        hwListeners.add(listener);
    }

    /**
     * Installs the leader-lease check (see {@link io.streamplatform.broker.cluster.Controller}):
     * quorum produces are refused while this broker cannot prove a live controller
     * still endorses its leadership, which fences a partitioned-away leader before
     * the controller promotes a replacement.
     */
    public void setLeaseCheck(java.util.function.BooleanSupplier check) {
        this.leaseCheck = check;
    }

    // ------------------------------------------------------------------
    // Role transitions, driven by controller metadata pushes.
    // ------------------------------------------------------------------

    public synchronized void onMetadata(ClusterMetadata snapshot) {
        Map<Integer, Set<TopicPartition>> followedByLeader = new HashMap<>();
        int leaderCount = 0;
        int followerCount = 0;
        for (Map.Entry<String, List<PartitionMeta>> topic : snapshot.topics().entrySet()) {
            for (PartitionMeta pm : topic.getValue()) {
                if (!pm.replicas().contains(config.brokerId())) continue;
                TopicPartition tp = new TopicPartition(topic.getKey(), pm.partition());
                if (pm.leaderId() == config.brokerId()) {
                    becomeLeader(tp, pm);
                    leaderCount++;
                } else {
                    becomeFollower(tp, pm);
                    followerCount++;
                    if (pm.hasLeader()) {
                        followedByLeader.computeIfAbsent(pm.leaderId(), k -> new HashSet<>()).add(tp);
                    }
                }
            }
        }
        rebuildFetchers(followedByLeader);
        metrics.leaderPartitions.set(leaderCount);
        metrics.followerPartitions.set(followerCount);
    }

    private void becomeLeader(TopicPartition tp, PartitionMeta pm) {
        PartitionState state = partitions.computeIfAbsent(tp,
                t -> new PartitionState(t, logManager.getOrCreate(t)));
        if (state.leaderState != null && state.leaderEpoch == pm.leaderEpoch()) return;
        state.leaderEpoch = pm.leaderEpoch();
        state.leaderId = config.brokerId();
        state.log.epochCache().maybeAssign(pm.leaderEpoch(), state.log.logEndOffset());
        state.leaderState = new LeaderState(pm.replicas());
        log.info("Became leader for {} (epoch {})", tp, pm.leaderEpoch());
        maybeAdvanceHighWatermark(state);
        fetchPurgatory.onDataAvailable(tp);
    }

    private void becomeFollower(TopicPartition tp, PartitionMeta pm) {
        PartitionState state = partitions.computeIfAbsent(tp,
                t -> new PartitionState(t, logManager.getOrCreate(t)));
        boolean wasLeader = state.leaderState != null;
        if (!wasLeader && state.leaderEpoch == pm.leaderEpoch() && state.leaderId == pm.leaderId()) return;
        state.leaderState = null;
        state.leaderEpoch = pm.leaderEpoch();
        state.leaderId = pm.leaderId();
        if (wasLeader) {
            log.info("Stepped down for {} (new leader {}, epoch {})", tp, pm.leaderId(), pm.leaderEpoch());
            producePurgatory.failAll(tp, ErrorCode.NOT_LEADER);
            fetchPurgatory.onDataAvailable(tp);
        }
    }

    private void rebuildFetchers(Map<Integer, Set<TopicPartition>> followedByLeader) {
        fetchers.entrySet().removeIf(e -> {
            if (!followedByLeader.containsKey(e.getKey())) {
                e.getValue().stop();
                return true;
            }
            return false;
        });
        followedByLeader.forEach((leaderId, tps) -> {
            ReplicaFetcher fetcher = fetchers.get(leaderId);
            if (fetcher == null) {
                fetcher = new ReplicaFetcher(config, leaderId, peers.to(leaderId), this);
                fetchers.put(leaderId, fetcher);
                fetcher.start();
            }
            fetcher.assign(tps);
        });
    }

    // ------------------------------------------------------------------
    // Leader-side: produce and fetch handling.
    // ------------------------------------------------------------------

    public CompletableFuture<Produce.PartitionResult> appendToLeader(
            String topic, int partition, byte[] batch, byte acks, int timeoutMs) {
        TopicPartition tp = new TopicPartition(topic, partition);
        PartitionState state = partitions.get(tp);
        LeaderState leader = state == null ? null : state.leaderState;
        if (leader == null) {
            return CompletableFuture.completedFuture(
                    new Produce.PartitionResult(partition, ErrorCode.NOT_LEADER, -1));
        }
        if (acks == Produce.ACKS_QUORUM && !leaseCheck.getAsBoolean()) {
            // Lease expired: we may already have been deposed without knowing it.
            return CompletableFuture.completedFuture(
                    new Produce.PartitionResult(partition, ErrorCode.NOT_LEADER, -1));
        }
        PartitionLog.AppendResult appended;
        try {
            appended = state.log.appendAsLeader(batch, state.leaderEpoch);
        } catch (CorruptBatchException e) {
            return CompletableFuture.completedFuture(
                    new Produce.PartitionResult(partition, ErrorCode.CORRUPT_RECORD, -1));
        }
        int recordCount = (int) (appended.lastOffset() - appended.baseOffset() + 1);
        metrics.messagesIn.labels(topic).inc(recordCount);
        metrics.bytesIn.labels(topic).inc(batch.length);
        // New data: wake follower fetches; for RF=1 the HW advances immediately.
        maybeAdvanceHighWatermark(state);
        fetchPurgatory.onDataAvailable(tp);
        if (acks == Produce.ACKS_QUORUM && config.majorityOf(leader.replicas.size()) > 1) {
            return producePurgatory.await(tp, appended.lastOffset() + 1, timeoutMs)
                    .thenApply(err -> new Produce.PartitionResult(partition, err, appended.baseOffset()));
        }
        return CompletableFuture.completedFuture(
                new Produce.PartitionResult(partition, ErrorCode.NONE, appended.baseOffset()));
    }

    /**
     * Serves one fetch attempt immediately. Returns null if nothing is available
     * yet and the request is eligible for long-polling.
     */
    public Fetch.Response fetchNow(Fetch.Request request, boolean allowPark) {
        List<Fetch.PartitionData> out = new ArrayList<>(request.partitions().size());
        boolean anyData = false;
        boolean anyError = false;
        for (Fetch.PartitionFetch pf : request.partitions()) {
            Fetch.PartitionData data = fetchPartition(request.replicaId(), pf);
            if (data.error() != ErrorCode.NONE) anyError = true;
            if (data.batches() != null && data.batches().length > 0) anyData = true;
            out.add(data);
        }
        if (allowPark && !anyData && !anyError && request.maxWaitMs() > 0) {
            return null;
        }
        return new Fetch.Response(out);
    }

    public void parkFetch(Fetch.Request request, Runnable onWake) {
        List<TopicPartition> tps = request.partitions().stream().map(Fetch.PartitionFetch::tp).toList();
        fetchPurgatory.park(tps, request.maxWaitMs(), onWake);
    }

    private Fetch.PartitionData fetchPartition(int replicaId, Fetch.PartitionFetch pf) {
        TopicPartition tp = pf.tp();
        PartitionState state = partitions.get(tp);
        LeaderState leader = state == null ? null : state.leaderState;
        if (leader == null) {
            return new Fetch.PartitionData(tp, ErrorCode.NOT_LEADER, -1, -1, -1, null);
        }
        PartitionLog plog = state.log;
        boolean follower = replicaId >= 0;
        if (follower) {
            // Epoch divergence check (KIP-101 style): if the follower's last epoch
            // ended (on this leader) before the follower's fetch offset, the
            // follower has a conflicting suffix and must truncate.
            if (pf.lastFetchedEpoch() >= 0) {
                long epochEnd = plog.endOffsetForEpoch(pf.lastFetchedEpoch());
                if (epochEnd >= 0 && epochEnd < pf.fetchOffset()) {
                    return new Fetch.PartitionData(tp, ErrorCode.DIVERGING_EPOCH,
                            plog.highWatermark(), plog.logStartOffset(), epochEnd, null);
                }
            }
            if (pf.fetchOffset() > plog.logEndOffset()) {
                return new Fetch.PartitionData(tp, ErrorCode.DIVERGING_EPOCH,
                        plog.highWatermark(), plog.logStartOffset(), plog.logEndOffset(), null);
            }
            // A fetch at offset F acknowledges that the follower has everything < F.
            leader.followerEndOffsets.put(replicaId, pf.fetchOffset());
            maybeAdvanceHighWatermark(state);
        }
        long maxOffset = follower ? plog.logEndOffset() : plog.highWatermark();
        PartitionLog.ReadResult read = plog.read(pf.fetchOffset(), pf.maxBytes(), maxOffset);
        if (read.error() != ErrorCode.NONE) {
            return new Fetch.PartitionData(tp, read.error(), plog.highWatermark(), plog.logStartOffset(), -1, null);
        }
        byte[] batches = read.batches();
        if (batches != null) {
            metrics.bytesOut.labels(tp.topic()).inc(batches.length);
        }
        return new Fetch.PartitionData(tp, ErrorCode.NONE,
                plog.highWatermark(), plog.logStartOffset(), -1, batches);
    }

    private void maybeAdvanceHighWatermark(PartitionState state) {
        LeaderState leader = state.leaderState;
        if (leader == null) return;
        long[] endOffsets = new long[leader.replicas.size()];
        int i = 0;
        for (int replica : leader.replicas) {
            endOffsets[i++] = replica == config.brokerId()
                    ? state.log.logEndOffset()
                    : leader.followerEndOffsets.getOrDefault(replica, -1L);
        }
        java.util.Arrays.sort(endOffsets);
        int majority = config.majorityOf(endOffsets.length);
        long quorumOffset = endOffsets[endOffsets.length - majority];
        if (quorumOffset > state.log.highWatermark()) {
            state.log.updateHighWatermark(quorumOffset);
            long hw = state.log.highWatermark();
            metrics.highWatermark.labels(state.tp.topic(), Integer.toString(state.tp.partition())).set(hw);
            producePurgatory.onHighWatermark(state.tp, hw);
            fetchPurgatory.onDataAvailable(state.tp);
            for (Runnable listener : hwListeners) listener.run();
        }
    }

    // ------------------------------------------------------------------
    // Follower-side: applying leader data (called by ReplicaFetcher).
    // ------------------------------------------------------------------

    void applyFollowerData(TopicPartition tp, Fetch.PartitionData data) {
        PartitionState state = partitions.get(tp);
        if (state == null || state.leaderState != null) return; // No longer a follower.
        if (data.error() == ErrorCode.DIVERGING_EPOCH) {
            long truncateTo = Math.min(state.log.logEndOffset(), data.divergentEndOffset());
            log.info("Follower {} diverged on {}; truncating to {}", config.brokerId(), tp, truncateTo);
            state.log.truncateTo(truncateTo);
            return;
        }
        if (data.error() != ErrorCode.NONE) return;
        byte[] batches = data.batches();
        if (batches != null && batches.length > 0) {
            ByteBuffer buf = ByteBuffer.wrap(batches);
            for (int pos : RecordBatch.validBatchPositions(buf)) {
                ByteBuffer one = buf.duplicate();
                one.position(pos).limit(pos + RecordBatch.sizeOf(buf, pos));
                state.log.appendAsFollower(one);
            }
        }
        if (data.highWatermark() >= 0) {
            state.log.updateHighWatermark(data.highWatermark());
        }
        metrics.logEndOffset.labels(tp.topic(), Integer.toString(tp.partition())).set(state.log.logEndOffset());
    }

    long followerFetchOffset(TopicPartition tp) {
        PartitionState state = partitions.get(tp);
        return state == null ? -1 : state.log.logEndOffset();
    }

    int followerLastEpoch(TopicPartition tp) {
        PartitionState state = partitions.get(tp);
        return state == null ? -1 : state.log.latestEpoch();
    }

    // ------------------------------------------------------------------
    // Queries used by other components.
    // ------------------------------------------------------------------

    public boolean isLeader(TopicPartition tp) {
        PartitionState state = partitions.get(tp);
        return state != null && state.leaderState != null;
    }

    public PartitionLog logOf(TopicPartition tp) {
        PartitionState state = partitions.get(tp);
        return state == null ? null : state.log;
    }

    public int producePurgatorySize() {
        return producePurgatory.size();
    }

    public int fetchPurgatorySize() {
        return fetchPurgatory.size();
    }

    private void refreshGauges() {
        metrics.producePurgatorySize.set(producePurgatory.size());
        metrics.fetchPurgatorySize.set(fetchPurgatory.size());
        int underReplicated = 0;
        for (PartitionState state : partitions.values()) {
            LeaderState leader = state.leaderState;
            if (leader == null) continue;
            long hw = state.log.highWatermark();
            for (int replica : leader.replicas) {
                if (replica == config.brokerId()) continue;
                if (leader.followerEndOffsets.getOrDefault(replica, -1L) < hw) {
                    underReplicated++;
                    break;
                }
            }
        }
        metrics.underReplicatedPartitions.set(underReplicated);
    }

    @Override
    public void close() {
        fetchers.values().forEach(ReplicaFetcher::stop);
        scheduler.shutdownNow();
    }
}
