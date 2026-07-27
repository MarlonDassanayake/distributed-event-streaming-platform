package io.streamplatform.broker;

import io.streamplatform.broker.cluster.Controller;
import io.streamplatform.broker.cluster.MetadataStore;
import io.streamplatform.broker.cluster.PeerChannels;
import io.streamplatform.broker.group.GroupCoordinator;
import io.streamplatform.broker.net.BrokerServer;
import io.streamplatform.broker.replication.ReplicaManager;
import io.streamplatform.broker.storage.LogManager;
import io.streamplatform.broker.storage.PartitionLog;
import io.streamplatform.protocol.ApiKey;
import io.streamplatform.protocol.ErrorCode;
import io.streamplatform.protocol.TopicPartition;
import io.streamplatform.protocol.metadata.ClusterMetadata;
import io.streamplatform.protocol.msg.Admin;
import io.streamplatform.protocol.msg.ApiMessage;
import io.streamplatform.protocol.msg.Fetch;
import io.streamplatform.protocol.msg.Group;
import io.streamplatform.protocol.msg.Internal;
import io.streamplatform.protocol.msg.Produce;
import io.streamplatform.transport.FaultInjector;
import io.prometheus.client.exporter.HTTPServer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CompletableFuture;

/**
 * One broker: storage, replication, control plane, group coordination
 * and the Netty front end, wired together. Also the request router.
 */
public final class Broker implements AutoCloseable, BrokerServer.Router {

    private static final Logger log = LoggerFactory.getLogger(Broker.class);

    private final BrokerConfig config;
    private final BrokerMetrics metrics;
    private final LogManager logManager;
    private final MetadataStore metadataStore;
    private final PeerChannels peers;
    private final ReplicaManager replicaManager;
    private final GroupCoordinator groupCoordinator;
    private final Controller controller;
    private final BrokerServer server;
    private HTTPServer metricsServer;

    public Broker(BrokerConfig config) {
        this(config, true);
    }

    public Broker(BrokerConfig config, boolean standaloneProcess) {
        this.config = config;
        this.metrics = new BrokerMetrics(standaloneProcess);
        this.logManager = new LogManager(config.dataDir(), config.logConfig());
        this.metadataStore = new MetadataStore(config.dataDir());
        this.peers = new PeerChannels(config.brokerId(), config.clusterMembers());
        this.replicaManager = new ReplicaManager(config, logManager, peers, metrics);
        this.groupCoordinator = new GroupCoordinator(config, replicaManager, logManager, metrics);
        this.controller = new Controller(config, metadataStore, peers, logManager, metrics,
                this::applyMetadataLocally);
        this.replicaManager.setLeaseCheck(controller::leaseValid);
        this.server = new BrokerServer(config.brokerId(), config.port(), this, metrics);
    }

    public void start() {
        try {
            server.start();
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException("Interrupted while binding server", e);
        }
        if (config.metricsPort() > 0) {
            try {
                metricsServer = new HTTPServer.Builder()
                        .withPort(config.metricsPort())
                        .withRegistry(metrics.registry)
                        .build();
                log.info("Prometheus metrics on port {}", config.metricsPort());
            } catch (IOException e) {
                throw new IllegalStateException("Failed to start metrics endpoint", e);
            }
        }
        // Re-adopt any persisted roles from the last run, then join the cluster.
        ClusterMetadata persisted = metadataStore.current();
        if (persisted.version() > 0) {
            replicaManager.onMetadata(persisted);
            groupCoordinator.onMetadata(persisted);
        }
        controller.start();
        log.info("Broker {} started on port {} (data dir {})", config.brokerId(), config.port(), config.dataDir());
    }

    private void applyMetadataLocally(ClusterMetadata snapshot) {
        ClusterMetadata applied = metadataStore.apply(snapshot);
        if (applied != null) {
            replicaManager.onMetadata(applied);
            groupCoordinator.onMetadata(applied);
            controller.onMetadataApplied(applied);
        }
    }

    // ------------------------------------------------------------------
    // Request routing.
    // ------------------------------------------------------------------

    @Override
    public boolean shouldDrop(ApiKey apiKey, ApiMessage request) {
        int sender = switch (apiKey) {
            case VOTE -> ((Internal.VoteRequest) request).candidateId();
            case APPLY_METADATA -> ((Internal.ApplyMetadataRequest) request).metadata().controllerId();
            case CLUSTER_STATE -> ((Internal.ClusterStateRequest) request).senderId();
            case REPLICA_STATE -> ((Internal.ReplicaStateRequest) request).senderId();
            case BROKER_PING -> ((Internal.BrokerPingRequest) request).controllerId();
            case FETCH -> ((Fetch.Request) request).replicaId();
            default -> -1;
        };
        return sender >= 0 && FaultInjector.isBlocked(
                PeerChannels.tag(config.brokerId()), PeerChannels.tag(sender));
    }

    @Override
    public CompletableFuture<ApiMessage> route(ApiKey apiKey, ApiMessage request, int senderHint) {
        try {
            return switch (apiKey) {
                case PRODUCE -> handleProduce((Produce.Request) request);
                case FETCH -> handleFetch((Fetch.Request) request);
                case METADATA -> done(new Admin.MetadataResponse(metadataStore.current()));
                case CREATE_TOPIC -> handleCreateTopic((Admin.CreateTopicRequest) request);
                case LIST_OFFSETS -> done(handleListOffsets((Admin.ListOffsetsRequest) request));
                case JOIN_GROUP -> groupCoordinator.handleJoin((Group.JoinRequest) request).thenApply(r -> r);
                case HEARTBEAT -> done(groupCoordinator.handleHeartbeat((Group.HeartbeatRequest) request));
                case LEAVE_GROUP -> done(groupCoordinator.handleLeave((Group.LeaveRequest) request));
                case OFFSET_COMMIT ->
                        groupCoordinator.handleOffsetCommit((Group.OffsetCommitRequest) request).thenApply(r -> r);
                case OFFSET_FETCH -> done(groupCoordinator.handleOffsetFetch((Group.OffsetFetchRequest) request));
                case VOTE -> done(controller.onVoteRequest((Internal.VoteRequest) request));
                case APPLY_METADATA -> handleApplyMetadata((Internal.ApplyMetadataRequest) request);
                case CLUSTER_STATE -> done(new Internal.ClusterStateResponse(
                        metadataStore.current().version() > 0, metadataStore.current()));
                case REPLICA_STATE -> done(handleReplicaState((Internal.ReplicaStateRequest) request));
                case BROKER_PING -> done(controller.onPing((Internal.BrokerPingRequest) request));
            };
        } catch (Exception e) {
            return CompletableFuture.failedFuture(e);
        }
    }

    private static CompletableFuture<ApiMessage> done(ApiMessage response) {
        return CompletableFuture.completedFuture(response);
    }

    private CompletableFuture<ApiMessage> handleProduce(Produce.Request request) {
        List<CompletableFuture<Produce.PartitionResult>> results = new ArrayList<>(request.batches().size());
        for (Produce.PartitionBatch pb : request.batches()) {
            results.add(replicaManager.appendToLeader(
                    request.topic(), pb.partition(), pb.batch(), request.acks(), request.timeoutMs()));
        }
        return CompletableFuture.allOf(results.toArray(CompletableFuture[]::new))
                .thenApply(v -> new Produce.Response(results.stream().map(CompletableFuture::join).toList()));
    }

    private CompletableFuture<ApiMessage> handleFetch(Fetch.Request request) {
        Fetch.Response immediate = replicaManager.fetchNow(request, true);
        if (immediate != null) {
            return done(immediate);
        }
        CompletableFuture<ApiMessage> future = new CompletableFuture<>();
        replicaManager.parkFetch(request, () -> future.complete(replicaManager.fetchNow(request, false)));
        return future;
    }

    private CompletableFuture<ApiMessage> handleCreateTopic(Admin.CreateTopicRequest request) {
        if (controller.isActive()) {
            return controller.createTopic(request.name(), request.partitions(), request.replicationFactor())
                    .thenApply(err -> new Admin.CreateTopicResponse(err));
        }
        int controllerId = metadataStore.current().controllerId();
        if (controllerId < 0 || peers.to(controllerId) == null) {
            return done(new Admin.CreateTopicResponse(ErrorCode.BROKER_NOT_AVAILABLE));
        }
        // Proxy to the active controller on the client's behalf.
        return peers.to(controllerId).send(ApiKey.CREATE_TOPIC, request, 5000)
                .exceptionally(e -> new Admin.CreateTopicResponse(ErrorCode.BROKER_NOT_AVAILABLE));
    }

    private ApiMessage handleListOffsets(Admin.ListOffsetsRequest request) {
        if (!replicaManager.isLeader(request.tp())) {
            return new Admin.ListOffsetsResponse(ErrorCode.NOT_LEADER, -1);
        }
        PartitionLog plog = replicaManager.logOf(request.tp());
        long offset = request.type() == Admin.LIST_EARLIEST ? plog.logStartOffset() : plog.highWatermark();
        return new Admin.ListOffsetsResponse(ErrorCode.NONE, offset);
    }

    private CompletableFuture<ApiMessage> handleApplyMetadata(Internal.ApplyMetadataRequest request) {
        if (request.metadata().controllerEpoch() < metadataStore.knownControllerEpoch()) {
            return done(new Internal.ApplyMetadataResponse(ErrorCode.FENCED_EPOCH));
        }
        applyMetadataLocally(request.metadata());
        return done(new Internal.ApplyMetadataResponse(ErrorCode.NONE));
    }

    private ApiMessage handleReplicaState(Internal.ReplicaStateRequest request) {
        List<Internal.ReplicaLogState> states = new ArrayList<>(request.partitions().size());
        for (TopicPartition tp : request.partitions()) {
            PartitionLog plog = logManager.get(tp);
            states.add(new Internal.ReplicaLogState(tp,
                    plog == null ? -1 : plog.latestEpoch(),
                    plog == null ? 0 : plog.logEndOffset()));
        }
        return new Internal.ReplicaStateResponse(states);
    }

    // ------------------------------------------------------------------
    // Lifecycle and test hooks.
    // ------------------------------------------------------------------

    public BrokerConfig config() {
        return config;
    }

    public boolean isController() {
        return controller.isActive();
    }

    public ClusterMetadata currentMetadata() {
        return metadataStore.current();
    }

    public boolean isLeader(TopicPartition tp) {
        return replicaManager.isLeader(tp);
    }

    /** Graceful shutdown: flushes logs and checkpoints. */
    @Override
    public void close() {
        shutdown(true);
    }

    /** Chaos-test hook: dies without flushing or saying goodbye, like kill -9. */
    public void shutdownAbruptly() {
        shutdown(false);
    }

    private void shutdown(boolean graceful) {
        try {
            controller.close();
            server.close();
            replicaManager.close();
            groupCoordinator.close();
            peers.close();
            if (metricsServer != null) {
                metricsServer.close();
            }
            if (graceful) {
                logManager.close();
            } else {
                logManager.closeAbruptly();
            }
        } catch (Exception e) {
            log.warn("Error during shutdown", e);
        }
        log.info("Broker {} stopped ({})", config.brokerId(), graceful ? "graceful" : "abrupt");
    }
}
