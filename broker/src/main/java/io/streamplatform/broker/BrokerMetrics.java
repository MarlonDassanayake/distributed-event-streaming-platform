package io.streamplatform.broker;

import io.prometheus.client.CollectorRegistry;
import io.prometheus.client.Counter;
import io.prometheus.client.Gauge;
import io.prometheus.client.Histogram;
import io.prometheus.client.hotspot.DefaultExports;

/** Prometheus metrics for one broker. */
public final class BrokerMetrics {

    public final CollectorRegistry registry;

    public final Counter messagesIn;
    public final Counter bytesIn;
    public final Counter bytesOut;
    public final Counter requests;
    public final Histogram requestLatency;
    public final Gauge leaderPartitions;
    public final Gauge followerPartitions;
    public final Gauge offlinePartitions;
    public final Gauge underReplicatedPartitions;
    public final Gauge controllerActive;
    public final Counter leaderElections;
    public final Gauge highWatermark;
    public final Gauge logEndOffset;
    public final Gauge consumerLag;
    public final Gauge groupMembers;
    public final Gauge producePurgatorySize;
    public final Gauge fetchPurgatorySize;
    public final Gauge activeConnections;

    public BrokerMetrics(boolean standalone) {
        // In-process test clusters need isolated registries; a real broker uses the
        // default registry so the HTTP exporter and hotspot metrics line up.
        this.registry = standalone ? CollectorRegistry.defaultRegistry : new CollectorRegistry(true);
        if (standalone) {
            DefaultExports.initialize();
        }
        messagesIn = Counter.build("broker_messages_in_total", "Records appended by leaders")
                .labelNames("topic").register(registry);
        bytesIn = Counter.build("broker_bytes_in_total", "Batch bytes appended by leaders")
                .labelNames("topic").register(registry);
        bytesOut = Counter.build("broker_bytes_out_total", "Batch bytes served to consumers and followers")
                .labelNames("topic").register(registry);
        requests = Counter.build("broker_requests_total", "Requests handled by api")
                .labelNames("api").register(registry);
        requestLatency = Histogram.build("broker_request_duration_seconds", "Request handling latency")
                .labelNames("api")
                .buckets(0.0005, 0.001, 0.0025, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5)
                .register(registry);
        leaderPartitions = Gauge.build("broker_leader_partitions", "Partitions this broker leads")
                .register(registry);
        followerPartitions = Gauge.build("broker_follower_partitions", "Partitions this broker follows")
                .register(registry);
        offlinePartitions = Gauge.build("broker_offline_partitions", "Partitions with no live leader (controller view)")
                .register(registry);
        underReplicatedPartitions = Gauge.build("broker_under_replicated_partitions",
                "Led partitions with a follower more than one fetch behind the high watermark").register(registry);
        controllerActive = Gauge.build("broker_controller_active", "1 if this broker is the active controller")
                .register(registry);
        leaderElections = Counter.build("broker_leader_elections_total",
                "Partition leader changes performed by this broker as controller").register(registry);
        highWatermark = Gauge.build("broker_high_watermark", "High watermark of led partitions")
                .labelNames("topic", "partition").register(registry);
        logEndOffset = Gauge.build("broker_log_end_offset", "Log end offset of hosted partitions")
                .labelNames("topic", "partition").register(registry);
        consumerLag = Gauge.build("broker_consumer_lag", "Committed-offset lag for partitions led by this broker")
                .labelNames("group", "topic", "partition").register(registry);
        groupMembers = Gauge.build("broker_group_members", "Members per consumer group (coordinator view)")
                .labelNames("group").register(registry);
        producePurgatorySize = Gauge.build("broker_produce_purgatory_size",
                "Produce requests awaiting quorum replication").register(registry);
        fetchPurgatorySize = Gauge.build("broker_fetch_purgatory_size",
                "Long-poll fetch requests parked for new data").register(registry);
        activeConnections = Gauge.build("broker_active_connections", "Open client/peer connections")
                .register(registry);
    }
}
