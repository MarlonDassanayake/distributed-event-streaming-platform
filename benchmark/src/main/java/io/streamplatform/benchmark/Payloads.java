package io.streamplatform.benchmark;

import java.nio.ByteBuffer;

/**
 * Benchmark record payload: {@code [long sendNanos][int producerId][long seq][padding]}.
 * The send timestamp is System.nanoTime() captured in the load generator at the
 * moment {@code send()} is called; producers and consumers run in the same JVM,
 * so end-to-end latency is a subtraction of two readings of one monotonic clock
 * (no cross-host clock skew).
 */
final class Payloads {

    static final int MIN_SIZE = Long.BYTES + Integer.BYTES + Long.BYTES;

    private Payloads() {}

    static byte[] create(int size, int producerId, long seq, long nowNanos) {
        byte[] payload = new byte[Math.max(size, MIN_SIZE)];
        ByteBuffer buf = ByteBuffer.wrap(payload);
        buf.putLong(nowNanos);
        buf.putInt(producerId);
        buf.putLong(seq);
        return payload;
    }

    static long sendNanos(byte[] payload) {
        return ByteBuffer.wrap(payload).getLong(0);
    }

    static int producerId(byte[] payload) {
        return ByteBuffer.wrap(payload).getInt(Long.BYTES);
    }

    static long seq(byte[] payload) {
        return ByteBuffer.wrap(payload).getLong(Long.BYTES + Integer.BYTES);
    }
}
