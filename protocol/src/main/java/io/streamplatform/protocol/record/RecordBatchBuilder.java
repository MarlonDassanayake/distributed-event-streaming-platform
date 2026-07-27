package io.streamplatform.protocol.record;

import java.io.ByteArrayOutputStream;
import java.nio.ByteBuffer;
import java.util.zip.CRC32C;

/**
 * Accumulates records and seals them into a single wire/disk batch.
 * Not thread-safe; the producer guards each builder with its partition lock.
 */
public final class RecordBatchBuilder {

    private final ByteArrayOutputStream records = new ByteArrayOutputStream();
    private int count;

    public void append(byte[] key, byte[] value) {
        writeChunk(key);
        writeChunk(value);
        count++;
    }

    private void writeChunk(byte[] bytes) {
        ByteBuffer len = ByteBuffer.allocate(Integer.BYTES);
        len.putInt(0, bytes == null ? -1 : bytes.length);
        records.writeBytes(len.array());
        if (bytes != null) records.writeBytes(bytes);
    }

    public int recordCount() {
        return count;
    }

    /** Current serialized size if sealed now. */
    public int sizeBytes() {
        return RecordBatch.HEADER_SIZE + records.size();
    }

    /**
     * Seals the batch. baseOffset and leaderEpoch are left as -1; the partition
     * leader assigns them on append (they are outside the CRC-covered region).
     */
    public byte[] build(long baseTimestampMs) {
        if (count == 0) throw new IllegalStateException("empty batch");
        byte[] recordBytes = records.toByteArray();
        ByteBuffer buf = ByteBuffer.allocate(RecordBatch.HEADER_SIZE + recordBytes.length);
        buf.putLong(RecordBatch.BASE_OFFSET_OFFSET, -1L);
        buf.putInt(RecordBatch.LENGTH_OFFSET, buf.capacity() - RecordBatch.LEADER_EPOCH_OFFSET);
        buf.putInt(RecordBatch.LEADER_EPOCH_OFFSET, -1);
        buf.put(RecordBatch.MAGIC_OFFSET, RecordBatch.MAGIC_V0);
        buf.put(RecordBatch.ATTRIBUTES_OFFSET, (byte) 0);
        buf.putInt(RecordBatch.LAST_OFFSET_DELTA_OFFSET, count - 1);
        buf.putLong(RecordBatch.BASE_TIMESTAMP_OFFSET, baseTimestampMs);
        buf.putInt(RecordBatch.RECORD_COUNT_OFFSET, count);
        buf.position(RecordBatch.RECORDS_OFFSET);
        buf.put(recordBytes);

        CRC32C crc = new CRC32C();
        ByteBuffer covered = buf.duplicate();
        covered.position(RecordBatch.MAGIC_OFFSET).limit(buf.capacity());
        crc.update(covered);
        buf.putInt(RecordBatch.CRC_OFFSET, (int) crc.getValue());
        return buf.array();
    }
}
