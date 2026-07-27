package io.streamplatform.broker.storage;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Path;

import static org.assertj.core.api.Assertions.assertThat;

class LeaderEpochCacheTest {

    @TempDir
    Path dir;

    @Test
    void tracksEpochStartsAndAnswersEndOffsets() {
        LeaderEpochCache cache = new LeaderEpochCache(dir.resolve("epochs"));
        cache.maybeAssign(1, 0);
        cache.maybeAssign(1, 5);   // Duplicate epoch: ignored.
        cache.maybeAssign(3, 10);
        assertThat(cache.latestEpoch()).isEqualTo(3);
        assertThat(cache.endOffsetForEpoch(1, 25)).isEqualTo(10);
        assertThat(cache.endOffsetForEpoch(2, 25)).isEqualTo(10);
        assertThat(cache.endOffsetForEpoch(3, 25)).isEqualTo(25);
        assertThat(cache.endOffsetForEpoch(0, 25)).isEqualTo(-1);
    }

    @Test
    void ignoresStaleEpochs() {
        LeaderEpochCache cache = new LeaderEpochCache(dir.resolve("epochs"));
        cache.maybeAssign(5, 0);
        cache.maybeAssign(3, 10); // Stale: never goes backwards.
        assertThat(cache.latestEpoch()).isEqualTo(5);
    }

    @Test
    void persistsAcrossReopen() {
        Path path = dir.resolve("epochs");
        LeaderEpochCache cache = new LeaderEpochCache(path);
        cache.maybeAssign(1, 0);
        cache.maybeAssign(2, 7);

        LeaderEpochCache reloaded = new LeaderEpochCache(path);
        assertThat(reloaded.latestEpoch()).isEqualTo(2);
        assertThat(reloaded.endOffsetForEpoch(1, 100)).isEqualTo(7);
    }

    @Test
    void truncationDropsEpochsBeyondOffset() {
        LeaderEpochCache cache = new LeaderEpochCache(dir.resolve("epochs"));
        cache.maybeAssign(1, 0);
        cache.maybeAssign(2, 10);
        cache.maybeAssign(3, 20);
        cache.truncateFrom(10);
        assertThat(cache.latestEpoch()).isEqualTo(1);
        assertThat(cache.endOffsetForEpoch(3, 10)).isEqualTo(10);
    }
}
