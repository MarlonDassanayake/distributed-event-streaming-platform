package io.streamplatform.client;

import java.net.InetSocketAddress;
import java.util.List;

/** Consumer tuning. */
public record ConsumerConfig(
        List<InetSocketAddress> bootstrap,
        String groupId,
        int sessionTimeoutMs,
        int rebalanceTimeoutMs,
        long heartbeatIntervalMs,
        int fetchMaxBytesPerPartition,
        int fetchMaxWaitMs,
        boolean fromEarliest) {

    public static ConsumerConfig of(String bootstrap, String groupId) {
        return new ConsumerConfig(ClientBase.parseBootstrap(bootstrap), groupId,
                6000, 15_000, 1500, 1024 * 1024, 250, true);
    }

    public ConsumerConfig withSessionTimeout(int sessionMs, long heartbeatMs) {
        return new ConsumerConfig(bootstrap, groupId, sessionMs, rebalanceTimeoutMs, heartbeatMs,
                fetchMaxBytesPerPartition, fetchMaxWaitMs, fromEarliest);
    }

    /** Start new subscriptions at the log tail instead of the earliest offset. */
    public ConsumerConfig startingAtLatest() {
        return new ConsumerConfig(bootstrap, groupId, sessionTimeoutMs, rebalanceTimeoutMs,
                heartbeatIntervalMs, fetchMaxBytesPerPartition, fetchMaxWaitMs, false);
    }
}
