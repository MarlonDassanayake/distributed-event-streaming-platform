package io.streamplatform.broker.storage;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;

/**
 * Sparse offset index for one log segment: fixed 8-byte entries of
 * (relativeOffset int32, filePosition int32), appended roughly every
 * {@code indexIntervalBytes} of log data. Entries are kept in memory (they are
 * tiny) and mirrored to disk; a corrupt or missing index is simply rebuilt from
 * the segment during recovery.
 */
public final class OffsetIndex implements AutoCloseable {

    private static final int ENTRY_SIZE = 8;

    private final Path path;
    private final long baseOffset;
    private final FileChannel channel;
    private long[] entries; // Packed: (relativeOffset << 32) | position
    private int count;

    public OffsetIndex(Path path, long baseOffset) {
        this.path = path;
        this.baseOffset = baseOffset;
        this.entries = new long[256];
        try {
            this.channel = FileChannel.open(path, StandardOpenOption.CREATE,
                    StandardOpenOption.READ, StandardOpenOption.WRITE);
            load();
        } catch (IOException e) {
            throw new StorageException("Failed to open index " + path, e);
        }
    }

    private void load() throws IOException {
        long size = channel.size() - channel.size() % ENTRY_SIZE;
        ByteBuffer buf = ByteBuffer.allocate((int) size);
        channel.read(buf, 0);
        buf.flip();
        long lastOffset = -1;
        while (buf.remaining() >= ENTRY_SIZE) {
            int rel = buf.getInt();
            int pos = buf.getInt();
            if (rel < lastOffset || pos < 0) break; // Corrupt tail; drop the rest.
            add(baseOffset + rel, pos, false);
            lastOffset = rel;
        }
        channel.truncate((long) count * ENTRY_SIZE);
    }

    public synchronized void append(long offset, int position) {
        add(offset, position, true);
    }

    private void add(long offset, int position, boolean persist) {
        int rel = (int) (offset - baseOffset);
        if (count == entries.length) {
            long[] grown = new long[entries.length * 2];
            System.arraycopy(entries, 0, grown, 0, count);
            entries = grown;
        }
        entries[count++] = ((long) rel << 32) | (position & 0xFFFFFFFFL);
        if (persist) {
            ByteBuffer buf = ByteBuffer.allocate(ENTRY_SIZE);
            buf.putInt(rel).putInt(position).flip();
            try {
                channel.write(buf, (long) (count - 1) * ENTRY_SIZE);
            } catch (IOException e) {
                throw new StorageException("Failed to append index entry " + path, e);
            }
        }
    }

    /**
     * Largest indexed file position whose offset is {@code <= targetOffset},
     * or 0 if the index has no entry at or below it.
     */
    public synchronized int floorPosition(long targetOffset) {
        long targetRel = targetOffset - baseOffset;
        int lo = 0;
        int hi = count - 1;
        int result = 0;
        while (lo <= hi) {
            int mid = (lo + hi) >>> 1;
            long rel = entries[mid] >>> 32;
            if (rel <= targetRel) {
                result = (int) (entries[mid] & 0xFFFFFFFFL);
                lo = mid + 1;
            } else {
                hi = mid - 1;
            }
        }
        return result;
    }

    /** Removes entries at file positions {@code >= position} after a log truncation. */
    public synchronized void truncateFromPosition(int position) {
        int keep = 0;
        while (keep < count && (entries[keep] & 0xFFFFFFFFL) < position) keep++;
        if (keep == count) return;
        count = keep;
        try {
            channel.truncate((long) count * ENTRY_SIZE);
        } catch (IOException e) {
            throw new StorageException("Failed to truncate index " + path, e);
        }
    }

    public synchronized void reset() {
        count = 0;
        try {
            channel.truncate(0);
        } catch (IOException e) {
            throw new StorageException("Failed to reset index " + path, e);
        }
    }

    public synchronized int entryCount() {
        return count;
    }

    public void flush() {
        try {
            channel.force(false);
        } catch (IOException e) {
            throw new StorageException("Failed to flush index " + path, e);
        }
    }

    @Override
    public void close() {
        try {
            channel.close();
        } catch (IOException e) {
            throw new StorageException("Failed to close index " + path, e);
        }
    }

    public void delete() {
        try {
            channel.close();
            Files.deleteIfExists(path);
        } catch (IOException e) {
            throw new StorageException("Failed to delete index " + path, e);
        }
    }
}
