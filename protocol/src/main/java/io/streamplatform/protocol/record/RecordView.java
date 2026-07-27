package io.streamplatform.protocol.record;

/** A single record materialized out of a {@link RecordBatch}. */
public record RecordView(long offset, long timestampMs, byte[] key, byte[] value) {}
