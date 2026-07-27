package io.streamplatform.broker.replication;

import io.streamplatform.protocol.TopicPartition;

import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * Long-poll fetch requests parked until one of their partitions has new data
 * (log-end advance for followers, high-watermark advance for consumers) or the
 * wait expires. A parked fetch fires exactly once; on wake the fetch is simply
 * re-executed against current log state.
 */
public final class FetchPurgatory {

    public final class Parked {
        private final Runnable onWake;
        private final List<TopicPartition> partitions;
        private final AtomicBoolean fired = new AtomicBoolean();

        private Parked(Runnable onWake, List<TopicPartition> partitions) {
            this.onWake = onWake;
            this.partitions = partitions;
        }

        void fire() {
            if (fired.compareAndSet(false, true)) {
                size.decrementAndGet();
                for (TopicPartition tp : partitions) {
                    Set<Parked> set = watchers.get(tp);
                    if (set != null) set.remove(this);
                }
                onWake.run();
            }
        }
    }

    private final Map<TopicPartition, Set<Parked>> watchers = new ConcurrentHashMap<>();
    private final ScheduledExecutorService timer;
    private final AtomicInteger size = new AtomicInteger();

    public FetchPurgatory(ScheduledExecutorService timer) {
        this.timer = timer;
    }

    public void park(List<TopicPartition> partitions, long maxWaitMs, Runnable onWake) {
        Parked parked = new Parked(onWake, partitions);
        size.incrementAndGet();
        for (TopicPartition tp : partitions) {
            watchers.computeIfAbsent(tp, t -> ConcurrentHashMap.newKeySet()).add(parked);
        }
        timer.schedule(parked::fire, maxWaitMs, TimeUnit.MILLISECONDS);
    }

    /** Wakes every fetch watching this partition. */
    public void onDataAvailable(TopicPartition tp) {
        Set<Parked> set = watchers.get(tp);
        if (set == null || set.isEmpty()) return;
        for (Parked parked : set) {
            parked.fire();
        }
    }

    public int size() {
        return size.get();
    }
}
