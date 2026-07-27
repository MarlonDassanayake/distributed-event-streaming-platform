package io.streamplatform.broker.storage;

/** Tunables for the on-disk log. */
public record LogConfig(int segmentBytes, int indexIntervalBytes, long flushIntervalMs) {

    public static final LogConfig DEFAULT = new LogConfig(256 * 1024 * 1024, 4096, 500);

    public static LogConfig forTests(int segmentBytes) {
        return new LogConfig(segmentBytes, 512, 50);
    }
}
