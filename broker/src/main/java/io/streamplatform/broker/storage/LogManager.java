package io.streamplatform.broker.storage;

import io.streamplatform.protocol.TopicPartition;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.stream.Stream;

/**
 * Owns every {@link PartitionLog} hosted by this broker. Logs live under
 * {@code <dataDir>/topics/<topic>/<partition>/} and are recovered lazily at
 * startup by scanning the directory tree. A background thread flushes active
 * segments and the high-watermark checkpoints on a fixed cadence (durability of
 * acknowledged data comes from quorum replication, not per-write fsync — the
 * same trade Kafka makes by default).
 */
public final class LogManager implements AutoCloseable {

    private static final Logger log = LoggerFactory.getLogger(LogManager.class);

    private final Path topicsDir;
    private final LogConfig config;
    private final Map<TopicPartition, PartitionLog> logs = new ConcurrentHashMap<>();
    private final ScheduledExecutorService flusher;

    public LogManager(Path dataDir, LogConfig config) {
        this.topicsDir = dataDir.resolve("topics");
        this.config = config;
        try {
            Files.createDirectories(topicsDir);
        } catch (IOException e) {
            throw new UncheckedIOException("Failed to create " + topicsDir, e);
        }
        loadExisting();
        this.flusher = Executors.newSingleThreadScheduledExecutor(r -> {
            Thread t = new Thread(r, "log-flusher");
            t.setDaemon(true);
            return t;
        });
        flusher.scheduleWithFixedDelay(this::flushAll, config.flushIntervalMs(), config.flushIntervalMs(),
                TimeUnit.MILLISECONDS);
    }

    private void loadExisting() {
        try (Stream<Path> topicDirs = Files.list(topicsDir)) {
            topicDirs.filter(Files::isDirectory).forEach(topicDir -> {
                String topic = topicDir.getFileName().toString();
                try (Stream<Path> partDirs = Files.list(topicDir)) {
                    partDirs.filter(Files::isDirectory).forEach(partDir -> {
                        int partition = Integer.parseInt(partDir.getFileName().toString());
                        TopicPartition tp = new TopicPartition(topic, partition);
                        logs.put(tp, new PartitionLog(partDir, config));
                    });
                } catch (IOException e) {
                    throw new UncheckedIOException("Failed to list " + topicDir, e);
                }
            });
        } catch (IOException e) {
            throw new UncheckedIOException("Failed to list " + topicsDir, e);
        }
        if (!logs.isEmpty()) {
            log.info("Recovered {} partition log(s)", logs.size());
        }
    }

    public PartitionLog getOrCreate(TopicPartition tp) {
        return logs.computeIfAbsent(tp,
                t -> new PartitionLog(topicsDir.resolve(t.topic()).resolve(Integer.toString(t.partition())), config));
    }

    public PartitionLog get(TopicPartition tp) {
        return logs.get(tp);
    }

    public Map<TopicPartition, PartitionLog> all() {
        return Map.copyOf(logs);
    }

    private void flushAll() {
        for (PartitionLog partitionLog : logs.values()) {
            try {
                partitionLog.flush();
            } catch (Exception e) {
                log.error("Periodic flush failed", e);
            }
        }
    }

    @Override
    public void close() {
        // Let any in-flight flush finish: interrupting a thread blocked in
        // FileChannel.force() closes the channel out from under us.
        flusher.shutdown();
        try {
            flusher.awaitTermination(2, TimeUnit.SECONDS);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
        logs.values().forEach(PartitionLog::close);
    }

    /** Chaos-test hook: releases files without flushing or checkpointing, like a crash. */
    public void closeAbruptly() {
        flusher.shutdownNow();
        logs.values().forEach(PartitionLog::closeAbruptly);
    }
}
