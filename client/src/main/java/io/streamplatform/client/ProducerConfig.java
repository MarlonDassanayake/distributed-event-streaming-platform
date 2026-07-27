package io.streamplatform.client;

import io.streamplatform.protocol.msg.Produce;

import java.net.InetSocketAddress;
import java.util.List;

/**
 * Producer tuning. Defaults favour durable, batched, backpressured production:
 * quorum acks, 64&nbsp;KiB batches sealed after at most {@code lingerMs}, a
 * bounded total buffer that blocks {@code send()} when full, and retries with
 * metadata refresh until the delivery timeout (at-least-once: a retry after a
 * lost ack may duplicate, it never silently drops).
 */
public record ProducerConfig(
        List<InetSocketAddress> bootstrap,
        byte acks,
        int batchSizeBytes,
        long lingerMs,
        long bufferMemoryBytes,
        int maxInFlightPerBroker,
        int requestTimeoutMs,
        long deliveryTimeoutMs,
        long maxBlockMs) {

    public static ProducerConfig of(String bootstrap) {
        return new ProducerConfig(ClientBase.parseBootstrap(bootstrap), Produce.ACKS_QUORUM,
                64 * 1024, 5, 64L * 1024 * 1024, 5, 10_000, 30_000, 10_000);
    }

    public ProducerConfig withAcks(byte newAcks) {
        return new ProducerConfig(bootstrap, newAcks, batchSizeBytes, lingerMs, bufferMemoryBytes,
                maxInFlightPerBroker, requestTimeoutMs, deliveryTimeoutMs, maxBlockMs);
    }

    public ProducerConfig withBatching(int newBatchSizeBytes, long newLingerMs) {
        return new ProducerConfig(bootstrap, acks, newBatchSizeBytes, newLingerMs, bufferMemoryBytes,
                maxInFlightPerBroker, requestTimeoutMs, deliveryTimeoutMs, maxBlockMs);
    }
}
