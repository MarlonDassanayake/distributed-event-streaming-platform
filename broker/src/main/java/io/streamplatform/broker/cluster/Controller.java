package io.streamplatform.broker.cluster;

import io.streamplatform.broker.BrokerConfig;
import io.streamplatform.broker.BrokerMetrics;
import io.streamplatform.broker.storage.LogManager;
import io.streamplatform.broker.storage.PartitionLog;
import io.streamplatform.protocol.ApiKey;
import io.streamplatform.protocol.ErrorCode;
import io.streamplatform.protocol.TopicPartition;
import io.streamplatform.protocol.metadata.BrokerNode;
import io.streamplatform.protocol.metadata.ClusterMetadata;
import io.streamplatform.protocol.metadata.PartitionMeta;
import io.streamplatform.protocol.msg.Internal;
import io.streamplatform.transport.RequestClient;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.function.Consumer;

/**
 * The cluster control plane. Exactly one broker acts as controller at a time,
 * elected by majority vote over monotonically increasing, persisted epochs
 * (a broker grants each epoch at most once, durably, so two controllers can
 * never share an epoch). The active controller heartbeats every broker, detects
 * failures, re-elects partition leaders and pushes full metadata snapshots.
 *
 * <p>Safety rules, in concert with quorum-acked produces:
 * <ul>
 *   <li>A controller that cannot reach a majority of the cluster resigns.</li>
 *   <li>A partition leader is re-elected only from live replicas whose log
 *       state was actually collected, and only when at least a majority of the
 *       replica set responded — the responder with the highest
 *       (epoch, logEndOffset) wins, which must hold every quorum-acked record
 *       (any two majorities of the replica set intersect).</li>
 *   <li>Leaders hold a lease: they stop acknowledging produces when they have
 *       not heard from a controller within the lease window, and the controller
 *       waits out two lease windows before re-electing, so a deposed leader has
 *       self-fenced before its successor can acknowledge anything.</li>
 * </ul>
 */
public final class Controller implements AutoCloseable {

    private static final Logger log = LoggerFactory.getLogger(Controller.class);
    private static final long RPC_TIMEOUT_MS = 600;

    private final BrokerConfig config;
    private final MetadataStore metadataStore;
    private final PeerChannels peers;
    private final LogManager logManager;
    private final BrokerMetrics metrics;
    private final Consumer<ClusterMetadata> localApply;
    private final ScheduledExecutorService executor;

    private volatile boolean active;
    private volatile int activeEpoch = -1;
    private volatile long lastControllerContactNanos = System.nanoTime();
    private final Map<Integer, Long> lastPingOkNanos = new ConcurrentHashMap<>();
    private volatile boolean closed;

    public Controller(BrokerConfig config, MetadataStore metadataStore, PeerChannels peers,
                      LogManager logManager, BrokerMetrics metrics, Consumer<ClusterMetadata> localApply) {
        this.config = config;
        this.metadataStore = metadataStore;
        this.peers = peers;
        this.logManager = logManager;
        this.metrics = metrics;
        this.localApply = localApply;
        this.executor = Executors.newSingleThreadScheduledExecutor(r -> {
            Thread t = new Thread(r, "controller-" + config.brokerId());
            t.setDaemon(true);
            return t;
        });
    }

    public void start() {
        lastControllerContactNanos = System.nanoTime();
        executor.scheduleWithFixedDelay(this::electionCheck, config.pingIntervalMs(), config.pingIntervalMs(),
                TimeUnit.MILLISECONDS);
        executor.scheduleWithFixedDelay(this::controllerTick, config.pingIntervalMs(), config.pingIntervalMs(),
                TimeUnit.MILLISECONDS);
    }

    public boolean isActive() {
        return active;
    }

    /**
     * Leader lease: a broker may only acknowledge quorum produces while it has
     * recent evidence of the current controller's blessing. The controller
     * itself always holds the lease while active.
     */
    public boolean leaseValid() {
        if (active) return true;
        return System.nanoTime() - lastControllerContactNanos < config.brokerTimeoutMs() * 1_000_000L;
    }

    // ------------------------------------------------------------------
    // Election.
    // ------------------------------------------------------------------

    private void electionCheck() {
        if (closed || active) return;
        long silentMs = (System.nanoTime() - lastControllerContactNanos) / 1_000_000;
        if (silentMs < config.electionTimeoutMs()) return;
        startElection();
    }

    private void startElection() {
        int proposedEpoch = metadataStore.knownControllerEpoch() + 1;
        if (!metadataStore.tryGrantEpoch(proposedEpoch)) return;
        log.info("Broker {} starting controller election for epoch {}", config.brokerId(), proposedEpoch);
        List<CompletableFuture<Boolean>> votes = new ArrayList<>();
        for (RequestClient client : peers.all().values()) {
            votes.add(client.send(ApiKey.VOTE,
                            new Internal.VoteRequest(config.brokerId(), proposedEpoch), RPC_TIMEOUT_MS)
                    .thenApply(r -> ((Internal.VoteResponse) r).granted())
                    .exceptionally(e -> false));
        }
        int granted = 1; // Own vote.
        for (CompletableFuture<Boolean> vote : votes) {
            if (vote.join()) granted++;
        }
        if (granted >= config.majority()) {
            becomeController(proposedEpoch);
        } else {
            log.info("Election for epoch {} failed ({}/{} votes)", proposedEpoch, granted, config.majority());
            lastControllerContactNanos = System.nanoTime(); // Back off before retrying.
        }
    }

    private void becomeController(int epoch) {
        // Adopt the freshest metadata snapshot any reachable broker has persisted.
        ClusterMetadata freshest = metadataStore.current();
        List<CompletableFuture<ClusterMetadata>> states = new ArrayList<>();
        for (RequestClient client : peers.all().values()) {
            states.add(client.send(ApiKey.CLUSTER_STATE,
                            new Internal.ClusterStateRequest(config.brokerId()), RPC_TIMEOUT_MS)
                    .thenApply(r -> {
                        Internal.ClusterStateResponse resp = (Internal.ClusterStateResponse) r;
                        return resp.hasState() ? resp.metadata() : null;
                    })
                    .exceptionally(e -> null));
        }
        for (CompletableFuture<ClusterMetadata> f : states) {
            ClusterMetadata m = f.join();
            if (m != null && (m.controllerEpoch() > freshest.controllerEpoch()
                    || (m.controllerEpoch() == freshest.controllerEpoch() && m.version() > freshest.version()))) {
                freshest = m;
            }
        }

        active = true;
        activeEpoch = epoch;
        lastControllerContactNanos = System.nanoTime();
        long now = System.nanoTime();
        for (int peerId : peers.all().keySet()) {
            lastPingOkNanos.put(peerId, now); // Grace period before declaring anyone dead.
        }

        Map<String, List<PartitionMeta>> topics = new TreeMap<>(freshest.topics());
        ensureOffsetsTopic(topics);
        ClusterMetadata snapshot = new ClusterMetadata(freshest.version() + 1, epoch, config.brokerId(),
                config.clusterMembers(), topics);
        // Re-elect any partition whose leader is dead or unset, now that we lead.
        snapshot = electLeaders(snapshot, deadBrokers());
        metrics.controllerActive.set(1);
        log.info("Broker {} is now controller (epoch {}, metadata v{})", config.brokerId(), epoch, snapshot.version());
        broadcast(snapshot);
    }

    private void resign(String reason) {
        if (!active) return;
        log.info("Controller {} resigning: {}", config.brokerId(), reason);
        active = false;
        activeEpoch = -1;
        metrics.controllerActive.set(0);
        lastControllerContactNanos = System.nanoTime();
    }

    // ------------------------------------------------------------------
    // Active-controller duties.
    // ------------------------------------------------------------------

    private void controllerTick() {
        if (closed || !active) return;
        ClusterMetadata current = metadataStore.current();
        int epoch = activeEpoch;
        List<CompletableFuture<Void>> pings = new ArrayList<>();
        for (Map.Entry<Integer, RequestClient> e : peers.all().entrySet()) {
            int peerId = e.getKey();
            pings.add(e.getValue().send(ApiKey.BROKER_PING,
                            new Internal.BrokerPingRequest(config.brokerId(), epoch, current.version()),
                            RPC_TIMEOUT_MS)
                    .thenAccept(r -> {
                        Internal.BrokerPingResponse resp = (Internal.BrokerPingResponse) r;
                        if (resp.error() == ErrorCode.FENCED_EPOCH) {
                            executor.execute(() -> resign("fenced by newer controller epoch"));
                            return;
                        }
                        lastPingOkNanos.put(peerId, System.nanoTime());
                        if (resp.metadataVersion() < current.version()) {
                            peers.to(peerId).send(ApiKey.APPLY_METADATA,
                                    new Internal.ApplyMetadataRequest(current), RPC_TIMEOUT_MS);
                        }
                    })
                    .exceptionally(err -> null));
        }
        for (CompletableFuture<Void> ping : pings) {
            ping.join();
        }
        if (!active) return;

        List<Integer> dead = deadBrokers();
        int reachable = config.clusterSize() - dead.size();
        if (reachable < config.majority()) {
            resign("lost contact with cluster majority");
            return;
        }
        maybeFailover(dead);
    }

    /** Peers with no successful ping within twice the lease window (see class doc). */
    private List<Integer> deadBrokers() {
        long cutoff = System.nanoTime() - 2 * config.brokerTimeoutMs() * 1_000_000L;
        List<Integer> dead = new ArrayList<>();
        for (Map.Entry<Integer, Long> e : lastPingOkNanos.entrySet()) {
            if (e.getValue() < cutoff) dead.add(e.getKey());
        }
        return dead;
    }

    private void maybeFailover(List<Integer> dead) {
        ClusterMetadata current = metadataStore.current();
        boolean needed = current.topics().values().stream().flatMap(List::stream)
                .anyMatch(pm -> !pm.hasLeader() || dead.contains(pm.leaderId()));
        if (!needed) return;
        ClusterMetadata updated = electLeaders(
                new ClusterMetadata(current.version() + 1, activeEpoch, config.brokerId(),
                        current.brokers(), current.topics()),
                dead);
        broadcast(updated);
    }

    /**
     * For every partition with a dead or missing leader: collect log state from
     * all live replicas and promote the most caught-up responder, provided a
     * majority of the replica set answered. Otherwise the partition goes (or
     * stays) offline rather than risk electing a stale leader.
     */
    private ClusterMetadata electLeaders(ClusterMetadata snapshot, List<Integer> dead) {
        Map<Integer, List<TopicPartition>> queries = new HashMap<>();
        List<TopicPartition> needsElection = new ArrayList<>();
        for (Map.Entry<String, List<PartitionMeta>> topic : snapshot.topics().entrySet()) {
            for (PartitionMeta pm : topic.getValue()) {
                if (pm.hasLeader() && !dead.contains(pm.leaderId())) continue;
                TopicPartition tp = new TopicPartition(topic.getKey(), pm.partition());
                needsElection.add(tp);
                for (int replica : pm.replicas()) {
                    if (replica == config.brokerId() || !dead.contains(replica)) {
                        queries.computeIfAbsent(replica, k -> new ArrayList<>()).add(tp);
                    }
                }
            }
        }
        if (needsElection.isEmpty()) return finish(snapshot, snapshot.topics());

        Map<TopicPartition, Map<Integer, Internal.ReplicaLogState>> byPartition = new HashMap<>();
        Map<Integer, CompletableFuture<Internal.ReplicaStateResponse>> futures = new HashMap<>();
        for (Map.Entry<Integer, List<TopicPartition>> q : queries.entrySet()) {
            int replicaId = q.getKey();
            if (replicaId == config.brokerId()) continue;
            futures.put(replicaId, peers.to(replicaId)
                    .send(ApiKey.REPLICA_STATE, new Internal.ReplicaStateRequest(config.brokerId(), q.getValue()),
                            RPC_TIMEOUT_MS)
                    .thenApply(r -> (Internal.ReplicaStateResponse) r)
                    .exceptionally(e -> null));
        }
        List<TopicPartition> selfQuery = queries.getOrDefault(config.brokerId(), List.of());
        for (TopicPartition tp : selfQuery) {
            PartitionLog plog = logManager.get(tp);
            int lastEpoch = plog == null ? -1 : plog.latestEpoch();
            long leo = plog == null ? 0 : plog.logEndOffset();
            byPartition.computeIfAbsent(tp, k -> new HashMap<>())
                    .put(config.brokerId(), new Internal.ReplicaLogState(tp, lastEpoch, leo));
        }
        futures.forEach((replicaId, future) -> {
            Internal.ReplicaStateResponse resp = future.join();
            if (resp == null) return;
            for (Internal.ReplicaLogState state : resp.states()) {
                byPartition.computeIfAbsent(state.tp(), k -> new HashMap<>()).put(replicaId, state);
            }
        });

        Map<String, List<PartitionMeta>> topics = new TreeMap<>();
        snapshot.topics().forEach((name, parts) -> topics.put(name, new ArrayList<>(parts)));
        for (TopicPartition tp : needsElection) {
            List<PartitionMeta> parts = topics.get(tp.topic());
            PartitionMeta pm = parts.get(tp.partition());
            Map<Integer, Internal.ReplicaLogState> responses = byPartition.getOrDefault(tp, Map.of());
            // A partition that has never had a leader (epoch 0) holds no data, so
            // any live replica may take it. Once it has been led, only a majority
            // of the replica set can safely certify the most caught-up survivor.
            int required = pm.leaderEpoch() == 0 && !pm.hasLeader()
                    ? 1 : config.majorityOf(pm.replicas().size());
            if (responses.size() < required) {
                if (pm.hasLeader()) {
                    log.warn("Partition {} offline: only {}/{} replicas reachable", tp, responses.size(), required);
                    parts.set(tp.partition(), pm.withLeader(-1, pm.leaderEpoch()));
                }
                continue;
            }
            // Walk candidates in preferred-replica order so ties (e.g. all-empty
            // logs at topic creation) spread leaders across the cluster.
            int best = -1;
            int bestEpoch = Integer.MIN_VALUE;
            long bestLeo = -1;
            int maxSeenEpoch = pm.leaderEpoch();
            for (int replica : pm.replicas()) {
                Internal.ReplicaLogState s = responses.get(replica);
                if (s == null) continue;
                maxSeenEpoch = Math.max(maxSeenEpoch, s.lastEpoch());
                if (s.lastEpoch() > bestEpoch || (s.lastEpoch() == bestEpoch && s.logEndOffset() > bestLeo)) {
                    best = replica;
                    bestEpoch = s.lastEpoch();
                    bestLeo = s.logEndOffset();
                }
            }
            int newEpoch = maxSeenEpoch + 1;
            parts.set(tp.partition(), pm.withLeader(best, newEpoch));
            metrics.leaderElections.inc();
            log.info("Elected broker {} as leader of {} (epoch {}, log end {})", best, tp, newEpoch, bestLeo);
        }
        return finish(snapshot, topics);
    }

    private ClusterMetadata finish(ClusterMetadata snapshot, Map<String, List<PartitionMeta>> topics) {
        long offline = topics.values().stream().flatMap(List::stream).filter(pm -> !pm.hasLeader()).count();
        metrics.offlinePartitions.set(offline);
        return new ClusterMetadata(snapshot.version(), snapshot.controllerEpoch(), snapshot.controllerId(),
                snapshot.brokers(), topics);
    }

    private void ensureOffsetsTopic(Map<String, List<PartitionMeta>> topics) {
        if (topics.containsKey(BrokerConfig.OFFSETS_TOPIC)) return;
        topics.put(BrokerConfig.OFFSETS_TOPIC,
                assignReplicas(config.offsetsPartitions(), config.offsetsReplicationFactor()));
    }

    /** Round-robin replica assignment over the static membership, leaders spread by partition. */
    private List<PartitionMeta> assignReplicas(int partitions, int replicationFactor) {
        List<BrokerNode> members = config.clusterMembers().stream()
                .sorted(java.util.Comparator.comparingInt(BrokerNode::id)).toList();
        List<PartitionMeta> out = new ArrayList<>(partitions);
        for (int p = 0; p < partitions; p++) {
            List<Integer> replicas = new ArrayList<>(replicationFactor);
            for (int r = 0; r < replicationFactor; r++) {
                replicas.add(members.get((p + r) % members.size()).id());
            }
            out.add(new PartitionMeta(p, -1, 0, replicas));
        }
        return out;
    }

    private void broadcast(ClusterMetadata snapshot) {
        localApply.accept(snapshot);
        for (RequestClient client : peers.all().values()) {
            client.send(ApiKey.APPLY_METADATA, new Internal.ApplyMetadataRequest(snapshot), RPC_TIMEOUT_MS);
        }
    }

    // ------------------------------------------------------------------
    // RPC entry points (called from the request handlers).
    // ------------------------------------------------------------------

    public Internal.VoteResponse onVoteRequest(Internal.VoteRequest request) {
        boolean granted = metadataStore.tryGrantEpoch(request.proposedEpoch());
        if (granted) {
            executor.execute(() -> {
                if (active && request.proposedEpoch() > activeEpoch) {
                    resign("granted vote to broker " + request.candidateId());
                }
            });
            lastControllerContactNanos = System.nanoTime(); // Defer our own candidacy.
        }
        return new Internal.VoteResponse(granted, metadataStore.knownControllerEpoch());
    }

    public Internal.BrokerPingResponse onPing(Internal.BrokerPingRequest request) {
        if (request.controllerEpoch() < metadataStore.knownControllerEpoch()) {
            return new Internal.BrokerPingResponse(ErrorCode.FENCED_EPOCH, metadataStore.current().version());
        }
        metadataStore.tryGrantEpoch(request.controllerEpoch());
        lastControllerContactNanos = System.nanoTime();
        if (active && request.controllerEpoch() > activeEpoch) {
            executor.execute(() -> resign("saw ping from newer controller " + request.controllerId()));
        }
        return new Internal.BrokerPingResponse(ErrorCode.NONE, metadataStore.current().version());
    }

    public void onMetadataApplied(ClusterMetadata snapshot) {
        lastControllerContactNanos = System.nanoTime();
        if (active && snapshot.controllerEpoch() > activeEpoch) {
            executor.execute(() -> resign("applied metadata from newer controller"));
        }
    }

    /** Creates a topic; must be called on the active controller. */
    public CompletableFuture<ErrorCode> createTopic(String name, int partitions, int replicationFactor) {
        CompletableFuture<ErrorCode> result = new CompletableFuture<>();
        executor.execute(() -> {
            if (!active) {
                result.complete(ErrorCode.NOT_CONTROLLER);
                return;
            }
            if (name == null || !name.matches("[a-zA-Z0-9._-]+") || name.startsWith("__")
                    || partitions < 1 || replicationFactor < 1 || replicationFactor > config.clusterSize()) {
                result.complete(ErrorCode.INVALID_REQUEST);
                return;
            }
            ClusterMetadata current = metadataStore.current();
            if (current.topics().containsKey(name)) {
                result.complete(ErrorCode.TOPIC_ALREADY_EXISTS);
                return;
            }
            Map<String, List<PartitionMeta>> topics = new TreeMap<>(current.topics());
            topics.put(name, assignReplicas(partitions, replicationFactor));
            ClusterMetadata updated = electLeaders(
                    new ClusterMetadata(current.version() + 1, activeEpoch, config.brokerId(),
                            current.brokers(), topics),
                    deadBrokers());
            broadcast(updated);
            result.complete(ErrorCode.NONE);
        });
        return result;
    }

    public int controllerId() {
        return metadataStore.current().controllerId();
    }

    @Override
    public void close() {
        closed = true;
        active = false;
        executor.shutdownNow();
    }
}
