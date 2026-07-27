package io.streamplatform.client;

import io.streamplatform.protocol.ApiKey;
import io.streamplatform.protocol.ErrorCode;
import io.streamplatform.protocol.metadata.BrokerNode;
import io.streamplatform.protocol.metadata.ClusterMetadata;
import io.streamplatform.protocol.metadata.PartitionMeta;
import io.streamplatform.protocol.msg.Admin;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.List;
import java.util.concurrent.TimeUnit;

/** Administrative client: topic creation and cluster inspection. */
public final class StreamAdmin extends ClientBase {

    private static final Logger log = LoggerFactory.getLogger(StreamAdmin.class);

    public StreamAdmin(String bootstrap) {
        super("stream-admin", parseBootstrap(bootstrap), 1);
    }

    /**
     * Creates a topic, retrying while the cluster elects a controller, then
     * waits until every partition has a live leader.
     */
    public void createTopic(String name, int partitions, int replicationFactor, long timeoutMs) {
        long deadline = System.nanoTime() + timeoutMs * 1_000_000L;
        ErrorCode last = ErrorCode.UNKNOWN;
        while (System.nanoTime() < deadline) {
            refreshMetadata();
            for (BrokerNode node : candidateBrokers()) {
                try {
                    Admin.CreateTopicResponse response = (Admin.CreateTopicResponse) sendTo(node,
                            ApiKey.CREATE_TOPIC,
                            new Admin.CreateTopicRequest(name, partitions, replicationFactor), 5000).join();
                    last = response.error();
                    if (last == ErrorCode.NONE || last == ErrorCode.TOPIC_ALREADY_EXISTS) {
                        awaitLeaders(name, deadline);
                        return;
                    }
                    if (last == ErrorCode.INVALID_REQUEST) {
                        throw new IllegalArgumentException("Invalid topic spec: " + name);
                    }
                } catch (IllegalArgumentException e) {
                    throw e;
                } catch (Exception e) {
                    log.debug("Create topic via {} failed: {}", node, e.toString());
                }
            }
            sleepQuietly(200);
        }
        throw new IllegalStateException("Could not create topic " + name + " (last error: " + last + ")");
    }

    private List<BrokerNode> candidateBrokers() {
        ClusterMetadata meta = metadata();
        if (!meta.brokers().isEmpty()) return meta.brokers();
        // No metadata yet: fall back to bootstrap by faking broker entries.
        refreshMetadata();
        return metadata().brokers();
    }

    private void awaitLeaders(String topic, long deadlineNanos) {
        while (System.nanoTime() < deadlineNanos) {
            ClusterMetadata meta = refreshMetadata();
            List<PartitionMeta> parts = meta.topics().get(topic);
            if (parts != null && parts.stream().allMatch(PartitionMeta::hasLeader)) return;
            sleepQuietly(100);
        }
        throw new IllegalStateException("Timed out waiting for leaders of topic " + topic);
    }

    /** Waits until the cluster has an active controller and the offsets topic is ready. */
    public void awaitClusterReady(long timeoutMs) {
        long deadline = System.nanoTime() + timeoutMs * 1_000_000L;
        while (System.nanoTime() < deadline) {
            ClusterMetadata meta = refreshMetadata();
            List<PartitionMeta> offsets = meta.topics().get("__offsets");
            if (meta.controllerId() >= 0 && offsets != null
                    && offsets.stream().allMatch(PartitionMeta::hasLeader)) {
                return;
            }
            sleepQuietly(100);
        }
        throw new IllegalStateException("Cluster not ready within " + timeoutMs + "ms");
    }

    private void sleepQuietly(long ms) {
        try {
            TimeUnit.MILLISECONDS.sleep(ms);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }
}
