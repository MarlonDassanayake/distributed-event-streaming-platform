package io.streamplatform.broker.storage;

import io.streamplatform.protocol.record.RecordBatch;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;

/**
 * One log segment: an append-only file of record batches plus a sparse offset
 * index. The segment is named by the offset of its first record.
 *
 * <p>Reads use positional I/O and may run concurrently with appends; the owning
 * {@link PartitionLog} serializes appends/truncations against each other.
 */
public final class LogSegment implements AutoCloseable {

    private final long baseOffset;
    private final Path logPath;
    private final FileChannel channel;
    private final OffsetIndex index;
    private final int indexIntervalBytes;

    private volatile int sizeBytes;
    private volatile long nextOffset;
    private int bytesSinceLastIndexEntry;

    public LogSegment(Path dir, long baseOffset, int indexIntervalBytes) {
        this.baseOffset = baseOffset;
        this.indexIntervalBytes = indexIntervalBytes;
        this.logPath = dir.resolve(fileName(baseOffset) + ".log");
        try {
            this.channel = FileChannel.open(logPath, StandardOpenOption.CREATE,
                    StandardOpenOption.READ, StandardOpenOption.WRITE);
            this.sizeBytes = (int) channel.size();
        } catch (IOException e) {
            throw new StorageException("Failed to open segment " + logPath, e);
        }
        this.index = new OffsetIndex(dir.resolve(fileName(baseOffset) + ".index"), baseOffset);
        this.nextOffset = baseOffset;
    }

    public static String fileName(long offset) {
        return String.format("%020d", offset);
    }

    public long baseOffset() {
        return baseOffset;
    }

    public long nextOffset() {
        return nextOffset;
    }

    public int sizeBytes() {
        return sizeBytes;
    }

    /** Appends one batch whose offsets/epoch have already been assigned. */
    public void append(ByteBuffer batch) {
        int batchStart = sizeBytes;
        int batchSize = batch.remaining();
        long batchBase = RecordBatch.baseOffset(batch, batch.position());
        long batchLast = RecordBatch.lastOffset(batch, batch.position());
        try {
            int written = 0;
            while (batch.hasRemaining()) {
                written += channel.write(batch, batchStart + written);
            }
        } catch (IOException e) {
            throw new StorageException("Failed to append to " + logPath, e);
        }
        if (bytesSinceLastIndexEntry >= indexIntervalBytes) {
            index.append(batchBase, batchStart);
            bytesSinceLastIndexEntry = 0;
        }
        bytesSinceLastIndexEntry += batchSize;
        sizeBytes = batchStart + batchSize;
        nextOffset = batchLast + 1;
    }

    private record BatchHeader(long baseOffset, long lastOffset, int position, int size) {}

    private BatchHeader headerAt(int position, int limit) {
        if (position + RecordBatch.HEADER_SIZE > limit) return null;
        ByteBuffer header = ByteBuffer.allocate(RecordBatch.HEADER_SIZE);
        try {
            int read = channel.read(header, position);
            if (read < RecordBatch.HEADER_SIZE) return null;
        } catch (IOException e) {
            throw new StorageException("Failed to read " + logPath, e);
        }
        header.flip();
        int size = RecordBatch.sizeOf(header, 0);
        if (size < RecordBatch.HEADER_SIZE || position + size > limit) return null;
        return new BatchHeader(RecordBatch.baseOffset(header, 0), RecordBatch.lastOffset(header, 0), position, size);
    }

    /**
     * Reads complete batches starting at the first batch containing
     * {@code fetchOffset}, stopping before {@code maxOffsetExclusive} and after
     * roughly {@code maxBytes} (always returning at least one eligible batch).
     * Returns null when nothing is readable at that offset.
     */
    public byte[] read(long fetchOffset, int maxBytes, long maxOffsetExclusive) {
        int limit = sizeBytes;
        int pos = index.floorPosition(fetchOffset);
        BatchHeader h = headerAt(pos, limit);
        while (h != null && h.lastOffset() < fetchOffset) {
            h = headerAt(h.position() + h.size(), limit);
        }
        if (h == null) return null;
        int start = h.position();
        int end = start;
        int accumulated = 0;
        while (h != null && h.lastOffset() < maxOffsetExclusive) {
            if (accumulated > 0 && accumulated + h.size() > maxBytes) break;
            end = h.position() + h.size();
            accumulated += h.size();
            h = headerAt(end, limit);
        }
        if (end == start) return null;
        ByteBuffer out = ByteBuffer.allocate(end - start);
        try {
            int read = 0;
            while (out.hasRemaining()) {
                int n = channel.read(out, start + read);
                if (n < 0) break;
                read += n;
            }
        } catch (IOException e) {
            throw new StorageException("Failed to read " + logPath, e);
        }
        return out.array();
    }

    /**
     * Trusted-restore path for segments that were rolled or checkpointed cleanly:
     * adopts the given end offset without re-reading the data.
     */
    void initNextOffset(long offset) {
        this.nextOffset = offset;
    }

    /**
     * Validates the whole segment after a restart: keeps the longest prefix of
     * CRC-valid batches, truncates any torn/corrupt tail, rebuilds the index, and
     * returns the next expected offset. The file is memory-mapped so recovery of
     * a large segment does not need a matching chunk of heap.
     */
    public long recover() {
        int fileSize;
        ByteBuffer all;
        try {
            fileSize = (int) channel.size();
            all = channel.map(FileChannel.MapMode.READ_ONLY, 0, fileSize);
        } catch (IOException e) {
            throw new StorageException("Failed to map " + logPath, e);
        }

        index.reset();
        bytesSinceLastIndexEntry = 0;
        long recoveredNext = baseOffset;
        int validEnd = 0;
        for (int pos : RecordBatch.validBatchPositions(all)) {
            int size = RecordBatch.sizeOf(all, pos);
            if (bytesSinceLastIndexEntry >= indexIntervalBytes) {
                index.append(RecordBatch.baseOffset(all, pos), pos);
                bytesSinceLastIndexEntry = 0;
            }
            bytesSinceLastIndexEntry += size;
            recoveredNext = RecordBatch.lastOffset(all, pos) + 1;
            validEnd = pos + size;
        }
        if (validEnd < fileSize) {
            try {
                channel.truncate(validEnd);
            } catch (IOException e) {
                throw new StorageException("Failed to truncate " + logPath, e);
            }
        }
        sizeBytes = validEnd;
        nextOffset = recoveredNext;
        return recoveredNext;
    }

    /**
     * Removes all records with offset {@code >= targetOffset}. Truncation points
     * fall on batch boundaries; if one ever landed inside a batch, the whole batch
     * is dropped (safe: only unacknowledged data can be truncated).
     */
    public void truncateTo(long targetOffset) {
        int limit = sizeBytes;
        int pos = index.floorPosition(targetOffset);
        BatchHeader h = headerAt(pos, limit);
        while (h != null && h.lastOffset() < targetOffset) {
            pos = h.position() + h.size();
            h = headerAt(pos, limit);
        }
        if (h == null) return; // Nothing at or beyond the target.
        try {
            channel.truncate(h.position());
        } catch (IOException e) {
            throw new StorageException("Failed to truncate " + logPath, e);
        }
        index.truncateFromPosition(h.position());
        sizeBytes = h.position();
        nextOffset = h.baseOffset();
        bytesSinceLastIndexEntry = 0;
    }

    public void flush() {
        try {
            channel.force(false);
        } catch (IOException e) {
            throw new StorageException("Failed to flush " + logPath, e);
        }
        index.flush();
    }

    @Override
    public void close() {
        try {
            channel.close();
        } catch (IOException e) {
            throw new StorageException("Failed to close " + logPath, e);
        }
        index.close();
    }

    public void delete() {
        try {
            channel.close();
            Files.deleteIfExists(logPath);
        } catch (IOException e) {
            throw new StorageException("Failed to delete " + logPath, e);
        }
        index.delete();
    }
}
