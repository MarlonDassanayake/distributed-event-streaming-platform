package io.streamplatform.broker;

import io.streamplatform.broker.storage.LogConfig;
import io.streamplatform.protocol.metadata.BrokerNode;

import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;

/**
 * Static configuration for one broker. Cluster membership is fixed up front
 * (e.g. {@code 1@broker1:9092,2@broker2:9092,3@broker3:9092}); leadership within
 * that membership is dynamic.
 */
public record BrokerConfig(
        int brokerId,
        String advertisedHost,
        int port,
        int metricsPort,
        Path dataDir,
        List<BrokerNode> clusterMembers,
        LogConfig logConfig,
        // Failure detection / election.
        long pingIntervalMs,
        long brokerTimeoutMs,
        long electionTimeoutBaseMs,
        long electionTimeoutPerIdMs,
        // Replication.
        int replicaMaxWaitMs,
        int replicaMaxBytesPerPartition,
        // Internal topic for consumer offsets.
        int offsetsPartitions,
        int offsetsReplicationFactor) {

    public static final String OFFSETS_TOPIC = "__offsets";

    public BrokerNode self() {
        return new BrokerNode(brokerId, advertisedHost, port);
    }

    public int clusterSize() {
        return clusterMembers.size();
    }

    public int majority() {
        return majorityOf(clusterMembers.size());
    }

    public int majorityOf(int replicaCount) {
        return replicaCount / 2 + 1;
    }

    /** Time with no controller contact after which this broker starts an election. */
    public long electionTimeoutMs() {
        return electionTimeoutBaseMs + brokerId * electionTimeoutPerIdMs;
    }

    public static List<BrokerNode> parseMembers(String spec) {
        List<BrokerNode> members = new ArrayList<>();
        for (String part : spec.split(",")) {
            String[] idAndAddr = part.trim().split("@");
            String[] hostPort = idAndAddr[1].split(":");
            members.add(new BrokerNode(Integer.parseInt(idAndAddr[0]), hostPort[0], Integer.parseInt(hostPort[1])));
        }
        return List.copyOf(members);
    }

    /** Builds a config from environment-style properties (see docker-compose.yml). */
    public static BrokerConfig fromProperties(Map<String, String> props) {
        int id = Integer.parseInt(require(props, "BROKER_ID"));
        List<BrokerNode> members = parseMembers(require(props, "BROKER_CLUSTER_MEMBERS"));
        BrokerNode self = members.stream().filter(m -> m.id() == id).findFirst()
                .orElseThrow(() -> new IllegalArgumentException("Broker id " + id + " not in cluster members"));
        return new BrokerConfig(
                id,
                self.host(),
                self.port(),
                Integer.parseInt(props.getOrDefault("BROKER_METRICS_PORT", "9394")),
                Path.of(props.getOrDefault("BROKER_DATA_DIR", "/var/lib/broker")),
                members,
                LogConfig.DEFAULT,
                250, 1000, 1500, 250,
                500, 4 * 1024 * 1024,
                1, Math.min(3, members.size()));
    }

    private static String require(Map<String, String> props, String key) {
        String value = props.get(key);
        if (value == null || value.isBlank()) throw new IllegalArgumentException("Missing config: " + key);
        return value;
    }

    /** Config for in-process test clusters with small segments and fast timeouts. */
    public static BrokerConfig forTests(int id, int port, int metricsPort, Path dataDir, List<BrokerNode> members) {
        return new BrokerConfig(id, "127.0.0.1", port, metricsPort, dataDir, members,
                LogConfig.forTests(1024 * 1024),
                100, 500, 700, 150,
                200, 1024 * 1024,
                1, Math.min(3, members.size()));
    }
}
