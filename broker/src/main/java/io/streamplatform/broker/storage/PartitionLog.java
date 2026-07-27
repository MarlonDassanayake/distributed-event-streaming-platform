package io.streamplatform.broker.storage;

import io.streamplatform.protocol.ErrorCode;
import io.streamplatform.protocol.record.RecordBatch;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.ByteBuffer;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Map;
import java.util.concurrent.ConcurrentSkipListMap;
import java.util.concurrent.locks.ReentrantReadWriteLock;
import java.util.stream.Stream;

/**
 * The replicated append-only log of one partition on one broker: an ordered set
 * of {@link LogSegment}s plus the leader-epoch history and the persisted high
 * watermark.
 *
 * <p>Two append paths exist. A leader assigns offsets and its own epoch to
 * incoming producer batches; a follower appends the leader's batches verbatim
 * and requires them to line up exactly with its log end offset. Consumers only
 * ever read up to the high watermark; replication decides where that is.
 */
public final class PartitionLog implements AutoCloseable {

    private static final Logger log = LoggerFactory.getLogger(PartitionLog.class);

    private final Path dir;
    private final LogConfig config;
    private final ConcurrentSkipListMap<Long, LogSegment> segments = new ConcurrentSkipListMap<>();
    private final LeaderEpochCache epochCache;
    private final CheckpointFile hwCheckpoint;
    private final ReentrantReadWriteLock lock = new ReentrantReadWriteLock();

    private volatile long logEndOffset;
    private volatile long highWatermark;

    public record AppendResult(long baseOffset, long lastOffset) {}

    public PartitionLog(Path dir, LogConfig config) {
        this.dir = dir;
        this.config = config;
        try {
            Files.createDirectories(dir);
        } catch (IOException e) {
            throw new UncheckedIOException("Failed to create " + dir, e);
        }
        this.epochCache = new LeaderEpochCache(dir.resolve("leader-epochs.checkpoint"));
        this.hwCheckpoint = new CheckpointFile(dir.resolve("hw.checkpoint"));
        loadSegments();
        long recoveredHw = readHighWatermarkCheckpoint();
        this.highWatermark = Math.min(recoveredHw, logEndOffset);
        epochCache.truncateFrom(logEndOffset + 1);
    }

    private void loadSegments() {
        try (Stream<Path> files = Files.list(dir)) {
            files.filter(p -> p.getFileName().toString().endsWith(".log"))
                    .sorted()
                    .forEach(p -> {
                        String name = p.getFileName().toString();
                        long base = Long.parseLong(name.substring(0, name.length() - ".log".length()));
                        segments.put(base, new LogSegment(dir, base, config.indexIntervalBytes()));
                    });
        } catch (IOException e) {
            throw new UncheckedIOException("Failed to list " + dir, e);
        }
        if (segments.isEmpty()) {
            segments.put(0L, new LogSegment(dir, 0, config.indexIntervalBytes()));
            logEndOffset = 0;
            return;
        }
        // Non-last segments were sealed at roll time: each one ends exactly where
        // the next begins, so they need no re-validation.
        Long previousBase = null;
        for (LogSegment seg : segments.values()) {
            if (previousBase != null) {
                segments.get(previousBase).initNextOffset(seg.baseOffset());
            }
            previousBase = seg.baseOffset();
        }
        LogSegment last = segments.lastEntry().getValue();
        long[] marker = readCleanShutdownMarker();
        if (marker != null && marker[1] == last.sizeBytes()) {
            // Clean shutdown and the segment is byte-for-byte where we left it:
            // the checkpointed end offset is trustworthy, skip the scan.
            last.initNextOffset(marker[0]);
            logEndOffset = marker[0];
        } else {
            // Crash (or anything unexpected): re-validate the active segment and
            // truncate any torn write.
            logEndOffset = last.recover();
            log.info("Recovered {} segment(s) from {}, logEndOffset={}", segments.size(), dir, logEndOffset);
        }
    }

    /** Returns {endOffset, activeSegmentSizeBytes} or null. Single use: deleted on read. */
    private long[] readCleanShutdownMarker() {
        Path marker = dir.resolve("clean-shutdown");
        try {
            if (!Files.exists(marker)) return null;
            String[] parts = Files.readString(marker).trim().split(" ");
            Files.delete(marker); // A crash before the next clean close must trigger recovery.
            if (parts.length != 2) return null;
            return new long[] {Long.parseLong(parts[0]), Long.parseLong(parts[1])};
        } catch (IOException | NumberFormatException e) {
            return null;
        }
    }

    private void writeCleanShutdownMarker() {
        new CheckpointFile(dir.resolve("clean-shutdown")).write(java.util.List.of(
                logEndOffset + " " + segments.lastEntry().getValue().sizeBytes()));
    }

    private long readHighWatermarkCheckpoint() {
        for (String line : hwCheckpoint.readLines()) {
            try {
                return Long.parseLong(line.trim());
            } catch (NumberFormatException ignored) {
                // Fall through.
            }
        }
        return 0;
    }

    public long logEndOffset() {
        return logEndOffset;
    }

    public long logStartOffset() {
        return segments.firstKey();
    }

    public long highWatermark() {
        return highWatermark;
    }

    public int latestEpoch() {
        return epochCache.latestEpoch();
    }

    public LeaderEpochCache epochCache() {
        return epochCache;
    }

    /** Called by replication when the commit point advances; persisted periodically. */
    public void updateHighWatermark(long hw) {
        long clamped = Math.min(hw, logEndOffset);
        if (clamped > highWatermark) {
            highWatermark = clamped;
        }
    }

    /**
     * Leader append: assigns the next offsets and the current leader epoch to the
     * batch (both live outside the CRC), then writes it.
     */
    public AppendResult appendAsLeader(byte[] batchBytes, int leaderEpoch) {
        ByteBuffer batch = ByteBuffer.wrap(batchBytes);
        if (!RecordBatch.crcValid(batch, 0)) {
            throw new CorruptBatchException("CRC mismatch in produced batch");
        }
        lock.writeLock().lock();
        try {
            long base = logEndOffset;
            RecordBatch.setBaseOffset(batch, 0, base);
            RecordBatch.setLeaderEpoch(batch, 0, leaderEpoch);
            epochCache.maybeAssign(leaderEpoch, base);
            LogSegment segment = maybeRoll(batchBytes.length);
            segment.append(batch);
            long last = RecordBatch.lastOffset(ByteBuffer.wrap(batchBytes), 0);
            logEndOffset = last + 1;
            return new AppendResult(base, last);
        } finally {
            lock.writeLock().unlock();
        }
    }

    /**
     * Follower append: batches arrive with the leader's offsets and epoch and must
     * continue the log exactly at the current end offset.
     */
    public void appendAsFollower(ByteBuffer batch) {
        int pos = batch.position();
        if (!RecordBatch.crcValid(batch, pos)) {
            throw new CorruptBatchException("CRC mismatch in replicated batch");
        }
        lock.writeLock().lock();
        try {
            long base = RecordBatch.baseOffset(batch, pos);
            if (base != logEndOffset) {
                throw new StorageException("Non-contiguous replica append: expected " + logEndOffset + " got " + base);
            }
            epochCache.maybeAssign(RecordBatch.leaderEpoch(batch, pos), base);
            long last = RecordBatch.lastOffset(batch, pos);
            int size = RecordBatch.sizeOf(batch, pos);
            LogSegment segment = maybeRoll(size);
            segment.append(batch);
            logEndOffset = last + 1;
        } finally {
            lock.writeLock().unlock();
        }
    }

    private LogSegment maybeRoll(int incomingBytes) {
        LogSegment active = segments.lastEntry().getValue();
        if (active.sizeBytes() > 0 && active.sizeBytes() + incomingBytes > config.segmentBytes()) {
            active.flush();
            LogSegment fresh = new LogSegment(dir, logEndOffset, config.indexIntervalBytes());
            segments.put(logEndOffset, fresh);
            return fresh;
        }
        return active;
    }

    public record ReadResult(ErrorCode error, byte[] batches) {
        static final ReadResult EMPTY = new ReadResult(ErrorCode.NONE, null);
    }

    /**
     * Reads batches from {@code fetchOffset} up to {@code maxOffsetExclusive}
     * (the high watermark for consumers, the log end offset for followers).
     */
    public ReadResult read(long fetchOffset, int maxBytes, long maxOffsetExclusive) {
        lock.readLock().lock();
        try {
            if (fetchOffset < logStartOffset() || fetchOffset > logEndOffset) {
                return new ReadResult(ErrorCode.OFFSET_OUT_OF_RANGE, null);
            }
            if (fetchOffset >= maxOffsetExclusive) {
                return ReadResult.EMPTY;
            }
            Map.Entry<Long, LogSegment> entry = segments.floorEntry(fetchOffset);
            if (entry == null) {
                return new ReadResult(ErrorCode.OFFSET_OUT_OF_RANGE, null);
            }
            LogSegment segment = entry.getValue();
            byte[] data = segment.read(fetchOffset, maxBytes, maxOffsetExclusive);
            if (data == null && segment != segments.lastEntry().getValue()) {
                // The offset points at the tail of a rolled segment; serve the next one.
                Map.Entry<Long, LogSegment> next = segments.higherEntry(entry.getKey());
                if (next != null) {
                    data = next.getValue().read(fetchOffset, maxBytes, maxOffsetExclusive);
                }
            }
            return new ReadResult(ErrorCode.NONE, data);
        } finally {
            lock.readLock().unlock();
        }
    }

    /**
     * Follower truncation after divergence: removes all records at or beyond
     * {@code offset} and clamps the high watermark.
     */
    public void truncateTo(long offset) {
        lock.writeLock().lock();
        try {
            if (offset >= logEndOffset) return;
            while (segments.size() > 1 && segments.lastKey() >= offset) {
                segments.remove(segments.lastKey()).delete();
            }
            LogSegment last = segments.lastEntry().getValue();
            last.truncateTo(offset);
            logEndOffset = last.nextOffset();
            epochCache.truncateFrom(logEndOffset);
            if (highWatermark > logEndOffset) {
                highWatermark = logEndOffset;
            }
            log.info("Truncated {} to offset {}", dir.getFileName(), logEndOffset);
        } finally {
            lock.writeLock().unlock();
        }
    }

    /** Exclusive end offset of the newest epoch {@code <= requestedEpoch} (for divergence checks). */
    public long endOffsetForEpoch(int requestedEpoch) {
        return epochCache.endOffsetForEpoch(requestedEpoch, logEndOffset);
    }

    public void flush() {
        lock.readLock().lock();
        try {
            segments.lastEntry().getValue().flush();
            hwCheckpoint.write(java.util.List.of(Long.toString(highWatermark)));
        } finally {
            lock.readLock().unlock();
        }
    }

    @Override
    public void close() {
        lock.writeLock().lock();
        try {
            flushQuietly();
            segments.values().forEach(LogSegment::close);
            writeCleanShutdownMarker();
        } finally {
            lock.writeLock().unlock();
        }
    }

    /** Closes file handles without flushing or checkpointing (simulated crash). */
    public void closeAbruptly() {
        lock.writeLock().lock();
        try {
            segments.values().forEach(LogSegment::close);
        } finally {
            lock.writeLock().unlock();
        }
    }

    private void flushQuietly() {
        try {
            segments.lastEntry().getValue().flush();
            hwCheckpoint.write(java.util.List.of(Long.toString(highWatermark)));
        } catch (Exception e) {
            log.warn("Flush on close failed for {}", dir, e);
        }
    }
}
