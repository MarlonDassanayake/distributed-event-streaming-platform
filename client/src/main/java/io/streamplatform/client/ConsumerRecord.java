package io.streamplatform.client;

/** One record delivered to a consumer. */
public record ConsumerRecord(String topic, int partition, long offset, long timestampMs,
                             byte[] key, byte[] value) {}
