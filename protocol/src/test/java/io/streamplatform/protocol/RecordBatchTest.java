package io.streamplatform.protocol;

import io.streamplatform.protocol.record.RecordBatch;
import io.streamplatform.protocol.record.RecordBatchBuilder;
import io.streamplatform.protocol.record.RecordView;
import org.junit.jupiter.api.Test;

import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;

class RecordBatchTest {

    private static byte[] build(int count) {
        RecordBatchBuilder builder = new RecordBatchBuilder();
        for (int i = 0; i < count; i++) {
            builder.append(("key" + i).getBytes(StandardCharsets.UTF_8),
                    ("value" + i).getBytes(StandardCharsets.UTF_8));
        }
        return builder.build(1234567890L);
    }

    @Test
    void roundTripsRecords() {
        byte[] batch = build(5);
        ByteBuffer buf = ByteBuffer.wrap(batch);
        RecordBatch.setBaseOffset(buf, 0, 100);
        RecordBatch.setLeaderEpoch(buf, 0, 7);

        assertThat(RecordBatch.crcValid(buf, 0)).isTrue();
        assertThat(RecordBatch.baseOffset(buf, 0)).isEqualTo(100);
        assertThat(RecordBatch.leaderEpoch(buf, 0)).isEqualTo(7);
        assertThat(RecordBatch.lastOffset(buf, 0)).isEqualTo(104);
        assertThat(RecordBatch.recordCount(buf, 0)).isEqualTo(5);
        assertThat(RecordBatch.baseTimestamp(buf, 0)).isEqualTo(1234567890L);

        List<RecordView> records = RecordBatch.records(buf, 0);
        assertThat(records).hasSize(5);
        assertThat(records.get(3).offset()).isEqualTo(103);
        assertThat(new String(records.get(3).key(), StandardCharsets.UTF_8)).isEqualTo("key3");
        assertThat(new String(records.get(3).value(), StandardCharsets.UTF_8)).isEqualTo("value3");
    }

    @Test
    void offsetAndEpochAssignmentDoesNotBreakCrc() {
        byte[] batch = build(3);
        ByteBuffer buf = ByteBuffer.wrap(batch);
        assertThat(RecordBatch.crcValid(buf, 0)).isTrue();
        RecordBatch.setBaseOffset(buf, 0, 42);
        RecordBatch.setLeaderEpoch(buf, 0, 3);
        assertThat(RecordBatch.crcValid(buf, 0)).isTrue();
    }

    @Test
    void detectsPayloadCorruption() {
        byte[] batch = build(3);
        batch[RecordBatch.RECORDS_OFFSET + 5] ^= 0x5A;
        assertThat(RecordBatch.crcValid(ByteBuffer.wrap(batch), 0)).isFalse();
    }

    @Test
    void walksConsecutiveBatchesAndStopsAtTornWrite() {
        byte[] a = build(2);
        byte[] b = build(3);
        ByteBuffer buf = ByteBuffer.allocate(a.length + b.length - 4); // Torn tail.
        buf.put(a);
        buf.put(b, 0, b.length - 4);
        buf.flip();
        List<Integer> positions = RecordBatch.validBatchPositions(buf);
        assertThat(positions).containsExactly(0);
    }

    @Test
    void nullKeysSupported() {
        RecordBatchBuilder builder = new RecordBatchBuilder();
        builder.append(null, "value".getBytes(StandardCharsets.UTF_8));
        ByteBuffer buf = ByteBuffer.wrap(builder.build(1L));
        List<RecordView> records = RecordBatch.records(buf, 0);
        assertThat(records.getFirst().key()).isNull();
        assertThat(records.getFirst().value()).isNotNull();
    }
}
