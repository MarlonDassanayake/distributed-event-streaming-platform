package io.streamplatform.protocol.record;

import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.util.ArrayList;
import java.util.List;
import java.util.zip.CRC32C;

/**
 * The on-wire and on-disk format for a batch of records. The same bytes a producer
 * sends are appended (after validation and offset/epoch assignment) to the log and
 * later served back to consumers and replicating followers.
 *
 * <pre>
 * baseOffset      int64   assigned by the partition leader (excluded from CRC)
 * batchLength     int32   bytes following this field       (excluded from CRC)
 * leaderEpoch     int32   epoch of the leader that appended (excluded from CRC)
 * crc32c          int32   CRC-32C of everything after this field
 * magic           int8    format version (currently 0)
 * attributes      int8    reserved
 * lastOffsetDelta int32   offset delta of the final record in the batch
 * baseTimestamp   int64   producer wall-clock time for the batch, ms
 * recordCount     int32
 * records         recordCount x [keyLen int32 | key | valueLen int32 | value]
 * </pre>
 *
 * baseOffset, batchLength and leaderEpoch are deliberately outside the CRC so the
 * leader can assign them without recomputing the checksum over the payload.
 */
public final class RecordBatch {

    public static final byte MAGIC_V0 = 0;

    public static final int BASE_OFFSET_OFFSET = 0;
    public static final int LENGTH_OFFSET = 8;
    public static final int LEADER_EPOCH_OFFSET = 12;
    public static final int CRC_OFFSET = 16;
    public static final int MAGIC_OFFSET = 20;
    public static final int ATTRIBUTES_OFFSET = 21;
    public static final int LAST_OFFSET_DELTA_OFFSET = 22;
    public static final int BASE_TIMESTAMP_OFFSET = 26;
    public static final int RECORD_COUNT_OFFSET = 34;
    public static final int RECORDS_OFFSET = 38;
    public static final int HEADER_SIZE = RECORDS_OFFSET;

    private RecordBatch() {}

    /** Total size in bytes of the batch starting at {@code pos} in {@code buf}. */
    public static int sizeOf(ByteBuffer buf, int pos) {
        return LENGTH_OFFSET + Integer.BYTES + buf.getInt(pos + LENGTH_OFFSET);
    }

    public static long baseOffset(ByteBuffer buf, int pos) {
        return buf.getLong(pos + BASE_OFFSET_OFFSET);
    }

    public static void setBaseOffset(ByteBuffer buf, int pos, long baseOffset) {
        buf.putLong(pos + BASE_OFFSET_OFFSET, baseOffset);
    }

    public static int leaderEpoch(ByteBuffer buf, int pos) {
        return buf.getInt(pos + LEADER_EPOCH_OFFSET);
    }

    public static void setLeaderEpoch(ByteBuffer buf, int pos, int epoch) {
        buf.putInt(pos + LEADER_EPOCH_OFFSET, epoch);
    }

    public static int lastOffsetDelta(ByteBuffer buf, int pos) {
        return buf.getInt(pos + LAST_OFFSET_DELTA_OFFSET);
    }

    public static long lastOffset(ByteBuffer buf, int pos) {
        return baseOffset(buf, pos) + lastOffsetDelta(buf, pos);
    }

    public static int recordCount(ByteBuffer buf, int pos) {
        return buf.getInt(pos + RECORD_COUNT_OFFSET);
    }

    public static long baseTimestamp(ByteBuffer buf, int pos) {
        return buf.getLong(pos + BASE_TIMESTAMP_OFFSET);
    }

    /** Recomputes the CRC-32C over the covered region and compares with the stored value. */
    public static boolean crcValid(ByteBuffer buf, int pos) {
        int size = sizeOf(buf, pos);
        if (pos + size > buf.limit()) return false;
        CRC32C crc = new CRC32C();
        ByteBuffer slice = buf.duplicate().order(ByteOrder.BIG_ENDIAN);
        slice.position(pos + MAGIC_OFFSET).limit(pos + size);
        crc.update(slice);
        return ((int) crc.getValue()) == buf.getInt(pos + CRC_OFFSET);
    }

    /** Parses the records of the batch at {@code pos} into materialized views. */
    public static List<RecordView> records(ByteBuffer buf, int pos) {
        long baseOffset = baseOffset(buf, pos);
        long timestamp = baseTimestamp(buf, pos);
        int count = recordCount(buf, pos);
        List<RecordView> out = new ArrayList<>(count);
        int cursor = pos + RECORDS_OFFSET;
        for (int i = 0; i < count; i++) {
            int keyLen = buf.getInt(cursor);
            cursor += Integer.BYTES;
            byte[] key = null;
            if (keyLen >= 0) {
                key = new byte[keyLen];
                buf.duplicate().position(cursor).get(key);
                cursor += keyLen;
            }
            int valueLen = buf.getInt(cursor);
            cursor += Integer.BYTES;
            byte[] value = null;
            if (valueLen >= 0) {
                value = new byte[valueLen];
                buf.duplicate().position(cursor).get(value);
                cursor += valueLen;
            }
            out.add(new RecordView(baseOffset + i, timestamp, key, value));
        }
        return out;
    }

    /**
     * Walks consecutive batches in {@code buf} between its position and limit,
     * returning the start position of each complete, CRC-valid batch. Stops at the
     * first incomplete or corrupt batch (used both for fetch responses and for
     * recovery scans of segment files).
     */
    public static List<Integer> validBatchPositions(ByteBuffer buf) {
        List<Integer> positions = new ArrayList<>();
        int pos = buf.position();
        while (pos + HEADER_SIZE <= buf.limit()) {
            int size = sizeOf(buf, pos);
            if (size < HEADER_SIZE || pos + size > buf.limit()) break;
            if (!crcValid(buf, pos)) break;
            positions.add(pos);
            pos += size;
        }
        return positions;
    }
}
