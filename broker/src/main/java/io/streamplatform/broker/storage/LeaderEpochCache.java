package io.streamplatform.broker.storage;

import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;

/**
 * Tracks the history of leader epochs in a partition's log as (epoch, startOffset)
 * pairs, persisted next to the segments. Used to answer "where does epoch E end?"
 * during follower truncation after leader failover, and to report the log's latest
 * epoch during leader election.
 */
public final class LeaderEpochCache {

    public record EpochEntry(int epoch, long startOffset) {}

    private final CheckpointFile file;
    private final List<EpochEntry> entries = new ArrayList<>();

    public LeaderEpochCache(Path checkpointPath) {
        this.file = new CheckpointFile(checkpointPath);
        for (String line : file.readLines()) {
            String[] parts = line.trim().split(" ");
            if (parts.length == 2) {
                entries.add(new EpochEntry(Integer.parseInt(parts[0]), Long.parseLong(parts[1])));
            }
        }
    }

    public synchronized int latestEpoch() {
        return entries.isEmpty() ? -1 : entries.getLast().epoch();
    }

    /** Records that {@code epoch} starts at {@code startOffset}, if not already known. */
    public synchronized void maybeAssign(int epoch, long startOffset) {
        if (!entries.isEmpty()) {
            EpochEntry last = entries.getLast();
            if (epoch < last.epoch()) return; // Stale; fenced elsewhere.
            if (epoch == last.epoch()) return;
        }
        entries.add(new EpochEntry(epoch, startOffset));
        flush();
    }

    /**
     * The exclusive end offset of the largest tracked epoch that is {@code <= epoch}:
     * the start offset of the next epoch, or {@code logEndOffset} if it is the
     * latest epoch. Returns -1 if no epoch {@code <= epoch} is known.
     */
    public synchronized long endOffsetForEpoch(int epoch, long logEndOffset) {
        for (int i = entries.size() - 1; i >= 0; i--) {
            if (entries.get(i).epoch() <= epoch) {
                return i + 1 < entries.size() ? entries.get(i + 1).startOffset() : logEndOffset;
            }
        }
        return -1;
    }

    /** Drops epochs whose start offset is at or beyond the truncation point. */
    public synchronized void truncateFrom(long offset) {
        boolean changed = entries.removeIf(e -> e.startOffset() >= offset);
        if (changed) flush();
    }

    public synchronized List<EpochEntry> entries() {
        return List.copyOf(entries);
    }

    private void flush() {
        List<String> lines = new ArrayList<>(entries.size());
        for (EpochEntry e : entries) lines.add(e.epoch() + " " + e.startOffset());
        file.write(lines);
    }
}
