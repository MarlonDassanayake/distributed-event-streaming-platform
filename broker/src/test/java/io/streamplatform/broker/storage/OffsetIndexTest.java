package io.streamplatform.broker.storage;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.io.RandomAccessFile;
import java.nio.file.Path;

import static org.assertj.core.api.Assertions.assertThat;

class OffsetIndexTest {

    @TempDir
    Path dir;

    @Test
    void floorLookupFindsLargestEntryAtOrBelowTarget() {
        try (OffsetIndex index = new OffsetIndex(dir.resolve("t.index"), 100)) {
            index.append(100, 0);
            index.append(150, 4096);
            index.append(220, 9000);
            assertThat(index.floorPosition(99)).isZero();
            assertThat(index.floorPosition(100)).isZero();
            assertThat(index.floorPosition(149)).isZero();
            assertThat(index.floorPosition(150)).isEqualTo(4096);
            assertThat(index.floorPosition(500)).isEqualTo(9000);
        }
    }

    @Test
    void persistsAndReloads() {
        Path path = dir.resolve("p.index");
        try (OffsetIndex index = new OffsetIndex(path, 0)) {
            index.append(0, 0);
            index.append(10, 2048);
        }
        try (OffsetIndex reloaded = new OffsetIndex(path, 0)) {
            assertThat(reloaded.entryCount()).isEqualTo(2);
            assertThat(reloaded.floorPosition(12)).isEqualTo(2048);
        }
    }

    @Test
    void dropsCorruptTailOnLoad() throws IOException {
        Path path = dir.resolve("c.index");
        try (OffsetIndex index = new OffsetIndex(path, 0)) {
            index.append(0, 0);
            index.append(10, 2048);
        }
        try (RandomAccessFile raf = new RandomAccessFile(path.toFile(), "rw")) {
            raf.seek(raf.length());
            raf.writeInt(5); // Out-of-order relative offset: corrupt.
            raf.writeInt(1);
        }
        try (OffsetIndex reloaded = new OffsetIndex(path, 0)) {
            assertThat(reloaded.entryCount()).isEqualTo(2);
        }
    }

    @Test
    void truncateFromPositionDropsEntries() {
        try (OffsetIndex index = new OffsetIndex(dir.resolve("x.index"), 0)) {
            index.append(0, 0);
            index.append(10, 2048);
            index.append(20, 4096);
            index.truncateFromPosition(2048);
            assertThat(index.entryCount()).isEqualTo(1);
            assertThat(index.floorPosition(100)).isZero();
        }
    }
}
