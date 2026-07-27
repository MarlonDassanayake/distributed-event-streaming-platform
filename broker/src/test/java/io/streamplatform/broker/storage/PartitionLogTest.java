package io.streamplatform.broker.storage;

import io.streamplatform.protocol.ErrorCode;
import io.streamplatform.protocol.record.RecordBatch;
import io.streamplatform.protocol.record.RecordBatchBuilder;
import io.streamplatform.protocol.record.RecordView;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.io.RandomAccessFile;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.stream.Stream;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class PartitionLogTest {

    @TempDir
    Path dir;

    private static final LogConfig SMALL_SEGMENTS = new LogConfig(2048, 256, 50);

    private static byte[] batchOf(String... values) {
        RecordBatchBuilder builder = new RecordBatchBuilder();
        for (String value : values) {
            builder.append(null, value.getBytes(StandardCharsets.UTF_8));
        }
        return builder.build(System.currentTimeMillis());
    }

    private static List<String> valuesIn(PartitionLog.ReadResult read) {
        List<String> out = new ArrayList<>();
        ByteBuffer buf = ByteBuffer.wrap(read.batches());
        for (int pos : RecordBatch.validBatchPositions(buf)) {
            for (RecordView record : RecordBatch.records(buf, pos)) {
                out.add(new String(record.value(), StandardCharsets.UTF_8));
            }
        }
        return out;
    }

    @Test
    void assignsSequentialOffsetsAcrossBatches() {
        try (PartitionLog log = new PartitionLog(dir, SMALL_SEGMENTS)) {
            PartitionLog.AppendResult first = log.appendAsLeader(batchOf("a", "b"), 1);
            PartitionLog.AppendResult second = log.appendAsLeader(batchOf("c"), 1);
            assertThat(first.baseOffset()).isZero();
            assertThat(first.lastOffset()).isEqualTo(1);
            assertThat(second.baseOffset()).isEqualTo(2);
            assertThat(log.logEndOffset()).isEqualTo(3);
        }
    }

    @Test
    void readsFromArbitraryOffsetsAcrossSegmentRolls() {
        try (PartitionLog log = new PartitionLog(dir, SMALL_SEGMENTS)) {
            for (int i = 0; i < 100; i++) {
                log.appendAsLeader(batchOf("v" + i, "w" + i), 1);
            }
            log.updateHighWatermark(log.logEndOffset());
            assertThat(segmentCount()).isGreaterThan(1);

            PartitionLog.ReadResult read = log.read(150, 1 << 20, log.highWatermark());
            assertThat(read.error()).isEqualTo(ErrorCode.NONE);
            assertThat(valuesIn(read).getFirst()).isEqualTo("v75"); // Offset 150 = batch 75.

            PartitionLog.ReadResult beyond = log.read(200, 1 << 20, log.highWatermark());
            assertThat(beyond.error()).isEqualTo(ErrorCode.NONE);
            assertThat(beyond.batches()).isNull();

            PartitionLog.ReadResult outOfRange = log.read(201, 1 << 20, log.highWatermark());
            assertThat(outOfRange.error()).isEqualTo(ErrorCode.OFFSET_OUT_OF_RANGE);
        }
    }

    @Test
    void consumersNeverSeePastHighWatermark() {
        try (PartitionLog log = new PartitionLog(dir, SMALL_SEGMENTS)) {
            log.appendAsLeader(batchOf("committed"), 1);
            log.appendAsLeader(batchOf("uncommitted"), 1);
            log.updateHighWatermark(1);
            PartitionLog.ReadResult read = log.read(0, 1 << 20, log.highWatermark());
            assertThat(valuesIn(read)).containsExactly("committed");
        }
    }

    @Test
    void survivesRestartWithSameContent() {
        try (PartitionLog log = new PartitionLog(dir, SMALL_SEGMENTS)) {
            for (int i = 0; i < 50; i++) {
                log.appendAsLeader(batchOf("m" + i), 2);
            }
            log.updateHighWatermark(50);
            log.flush();
        }
        try (PartitionLog reopened = new PartitionLog(dir, SMALL_SEGMENTS)) {
            assertThat(reopened.logEndOffset()).isEqualTo(50);
            assertThat(reopened.highWatermark()).isEqualTo(50);
            assertThat(reopened.latestEpoch()).isEqualTo(2);
            PartitionLog.ReadResult read = reopened.read(49, 1 << 20, 50);
            assertThat(valuesIn(read)).containsExactly("m49");
        }
    }

    @Test
    void abruptCloseRecoversViaFullScan() {
        PartitionLog log = new PartitionLog(dir, SMALL_SEGMENTS);
        for (int i = 0; i < 20; i++) {
            log.appendAsLeader(batchOf("x" + i), 1);
        }
        log.closeAbruptly(); // No clean-shutdown marker: reopen must scan.
        try (PartitionLog reopened = new PartitionLog(dir, SMALL_SEGMENTS)) {
            assertThat(reopened.logEndOffset()).isEqualTo(20);
            assertThat(reopened.appendAsLeader(batchOf("y"), 2).baseOffset()).isEqualTo(20);
        }
    }

    @Test
    void truncatesTornWriteOnRecovery() throws IOException {
        try (PartitionLog log = new PartitionLog(dir, SMALL_SEGMENTS)) {
            for (int i = 0; i < 10; i++) {
                log.appendAsLeader(batchOf("ok" + i), 1);
            }
            log.flush();
        }
        // Simulate a crash mid-write: append garbage (a torn batch) to the active segment.
        Path lastSegment = lastSegmentPath();
        try (RandomAccessFile raf = new RandomAccessFile(lastSegment.toFile(), "rw")) {
            raf.seek(raf.length());
            byte[] torn = batchOf("torn");
            raf.write(torn, 0, torn.length - 7);
        }
        try (PartitionLog reopened = new PartitionLog(dir, SMALL_SEGMENTS)) {
            assertThat(reopened.logEndOffset()).isEqualTo(10);
            PartitionLog.AppendResult appended = reopened.appendAsLeader(batchOf("after"), 2);
            assertThat(appended.baseOffset()).isEqualTo(10);
        }
    }

    @Test
    void followerAppendRequiresContiguousOffsets() {
        try (PartitionLog log = new PartitionLog(dir, SMALL_SEGMENTS)) {
            byte[] batch = batchOf("x");
            ByteBuffer assigned = ByteBuffer.wrap(batch);
            RecordBatch.setBaseOffset(assigned, 0, 5); // Log is empty; expected offset is 0.
            RecordBatch.setLeaderEpoch(assigned, 0, 1);
            assertThatThrownBy(() -> log.appendAsFollower(ByteBuffer.wrap(batch)))
                    .isInstanceOf(StorageException.class);
        }
    }

    @Test
    void truncateRemovesSuffixAndEpochEntries() {
        try (PartitionLog log = new PartitionLog(dir, SMALL_SEGMENTS)) {
            log.appendAsLeader(batchOf("a", "b"), 1);
            log.appendAsLeader(batchOf("c", "d"), 2);
            log.appendAsLeader(batchOf("e"), 3);
            assertThat(log.logEndOffset()).isEqualTo(5);

            log.truncateTo(2);
            assertThat(log.logEndOffset()).isEqualTo(2);
            assertThat(log.latestEpoch()).isEqualTo(1);

            PartitionLog.AppendResult appended = log.appendAsLeader(batchOf("c2"), 4);
            assertThat(appended.baseOffset()).isEqualTo(2);
            log.updateHighWatermark(3);
            assertThat(valuesIn(log.read(0, 1 << 20, 3))).containsExactly("a", "b", "c2");
        }
    }

    @Test
    void epochEndOffsetsAnswerDivergenceQueries() {
        try (PartitionLog log = new PartitionLog(dir, SMALL_SEGMENTS)) {
            log.appendAsLeader(batchOf("a", "b"), 1); // Epoch 1: offsets 0-1.
            log.appendAsLeader(batchOf("c"), 3);      // Epoch 3: offset 2.
            assertThat(log.endOffsetForEpoch(1)).isEqualTo(2);
            assertThat(log.endOffsetForEpoch(2)).isEqualTo(2); // Largest epoch <= 2 is 1.
            assertThat(log.endOffsetForEpoch(3)).isEqualTo(3);
            assertThat(log.endOffsetForEpoch(0)).isEqualTo(-1);
        }
    }

    @Test
    void rejectsCorruptProducerBatch() {
        try (PartitionLog log = new PartitionLog(dir, SMALL_SEGMENTS)) {
            byte[] batch = batchOf("x");
            batch[RecordBatch.RECORDS_OFFSET + 2] ^= 0x11;
            assertThatThrownBy(() -> log.appendAsLeader(batch, 1))
                    .isInstanceOf(CorruptBatchException.class);
        }
    }

    private int segmentCount() {
        try (Stream<Path> files = Files.list(dir)) {
            return (int) files.filter(p -> p.getFileName().toString().endsWith(".log")).count();
        } catch (IOException e) {
            throw new RuntimeException(e);
        }
    }

    private Path lastSegmentPath() throws IOException {
        try (Stream<Path> files = Files.list(dir)) {
            return files.filter(p -> p.getFileName().toString().endsWith(".log"))
                    .sorted()
                    .reduce((a, b) -> b)
                    .orElseThrow();
        }
    }
}
