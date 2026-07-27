package io.streamplatform.client;

/** Where an acknowledged record landed. */
public record RecordMetadata(String topic, int partition, long offset) {}
