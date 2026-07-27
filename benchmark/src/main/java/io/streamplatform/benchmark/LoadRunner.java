package io.streamplatform.benchmark;

import io.streamplatform.client.ConsumerConfig;
import io.streamplatform.client.ConsumerRecord;
import io.streamplatform.client.StreamConsumer;
import io.streamplatform.client.StreamProducer;
import io.streamplatform.client.ProducerConfig;
import org.HdrHistogram.ConcurrentHistogram;
import org.HdrHistogram.Histogram;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicLongArray;
import java.util.concurrent.locks.LockSupport;

/**
 * The synthetic load generator: N producer threads paced by a token bucket
 * toward a global target rate, and M group consumers, all in one JVM so
 * end-to-end latency is measured on a single monotonic clock. Producers stamp
 * each record with its send time and sequence; consumers record e2e latency
 * into an HdrHistogram and (optionally) track exactly which sequences arrived,
 * so the failover scenario can prove that every acknowledged record survived.
 */
final class LoadRunner implements AutoCloseable {

    private static final Logger log = LoggerFactory.getLogger(LoadRunner.class);
    /** Bucket width for the acked-throughput timeline used by failover analysis. */
    static final long TIMELINE_BUCKET_MS = 100;

    private final BenchConfig config;
    private final boolean trackSequences;
    private final List<StreamProducer> producers = new ArrayList<>();
    private final List<Thread> producerThreads = new ArrayList<>();
    private final List<StreamConsumer> consumers = new ArrayList<>();
    private final List<Thread> consumerThreads = new ArrayList<>();

    private final ConcurrentHistogram latencyMicros = new ConcurrentHistogram(1, 120_000_000L, 3);
    private final AtomicLong ackedInWindow = new AtomicLong();
    private final AtomicLong consumedInWindow = new AtomicLong();
    private final AtomicLong sendFailures = new AtomicLong();
    private final AtomicLong duplicates = new AtomicLong();
    private final AtomicLong totalAcked = new AtomicLong();
    private final AtomicLong totalConsumed = new AtomicLong();
    private final AtomicLongArray ackedTimeline;
    private final GrowingBitset[] ackedSeqs;
    private final GrowingBitset[] consumedSeqs;

    private final long startNanos = System.nanoTime();
    private final java.util.concurrent.CountDownLatch consumersReady;
    private volatile boolean measuring;
    private volatile boolean producing = true;
    private volatile boolean running = true;
    private volatile long currentTargetRate;

    LoadRunner(BenchConfig config, boolean trackSequences) {
        this.config = config;
        this.trackSequences = trackSequences;
        this.currentTargetRate = config.targetRate();
        int timelineBuckets = (int) ((config.warmupSeconds() + config.durationSeconds() + 300) * 1000L
                / TIMELINE_BUCKET_MS);
        this.ackedTimeline = new AtomicLongArray(timelineBuckets);
        this.consumersReady = new java.util.concurrent.CountDownLatch(config.consumers());
        this.ackedSeqs = new GrowingBitset[config.producers()];
        this.consumedSeqs = new GrowingBitset[config.producers()];
        for (int i = 0; i < config.producers(); i++) {
            ackedSeqs[i] = new GrowingBitset();
            consumedSeqs[i] = new GrowingBitset();
        }
    }

    void start() {
        String group = "bench-" + Long.toHexString(System.nanoTime());
        for (int c = 0; c < config.consumers(); c++) {
            // Start at the tail: an earlier run's records in the same topic must
            // not be replayed into this run's measurements.
            StreamConsumer consumer = new StreamConsumer(
                    ConsumerConfig.of(config.bootstrap(), group).startingAtLatest());
            consumers.add(consumer);
            Thread thread = new Thread(() -> consumerLoop(consumer), "bench-consumer-" + c);
            thread.setDaemon(true);
            consumerThreads.add(thread);
        }
        for (int p = 0; p < config.producers(); p++) {
            StreamProducer producer = new StreamProducer(ProducerConfig.of(config.bootstrap()));
            producers.add(producer);
            int producerId = p;
            Thread thread = new Thread(() -> producerLoop(producerId, producer), "bench-producer-" + p);
            thread.setDaemon(true);
            producerThreads.add(thread);
        }
        consumerThreads.forEach(Thread::start);
        producerThreads.forEach(Thread::start);
    }

    private void producerLoop(int producerId, StreamProducer producer) {
        // Nothing may be produced (and possibly acked) before every consumer is
        // assigned and positioned, or the zero-loss check could miss records.
        try {
            if (!consumersReady.await(60, TimeUnit.SECONDS)) {
                log.warn("Consumers not ready after 60s; producing anyway");
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            return;
        }
        long seq = 0;
        long next = System.nanoTime();
        while (running && producing) {
            long ratePerProducer = Math.max(1, currentTargetRate / config.producers());
            long intervalNanos = 1_000_000_000L / ratePerProducer;
            long now = System.nanoTime();
            if (now < next) {
                long behind = next - now;
                if (behind > 2_000_000L) {
                    LockSupport.parkNanos(1_000_000L);
                } else {
                    Thread.onSpinWait();
                }
                continue;
            }
            // Bounded catch-up: after a pause (GC, backpressure) recover at most
            // 200ms of backlog instead of an unbounded burst.
            if (now - next > 200_000_000L) {
                next = now - 200_000_000L;
            }
            next += intervalNanos;
            long thisSeq = seq++;
            byte[] payload = Payloads.create(config.recordBytes(), producerId, thisSeq, System.nanoTime());
            producer.send(config.topic(), null, payload).whenComplete((meta, err) -> {
                if (err != null) {
                    sendFailures.incrementAndGet();
                    return;
                }
                totalAcked.incrementAndGet();
                if (measuring) ackedInWindow.incrementAndGet();
                int bucket = (int) ((System.nanoTime() - startNanos) / 1_000_000L / TIMELINE_BUCKET_MS);
                if (bucket < ackedTimeline.length()) ackedTimeline.incrementAndGet(bucket);
                if (trackSequences) ackedSeqs[producerId].set(thisSeq);
            });
        }
    }

    private void consumerLoop(StreamConsumer consumer) {
        consumer.subscribe(List.of(config.topic()));
        long lastCommitNanos = System.nanoTime();
        boolean signaledReady = false;
        while (running) {
            List<ConsumerRecord> records = consumer.poll(250);
            if (!signaledReady && !consumer.assignment().isEmpty()) {
                signaledReady = true;
                consumersReady.countDown();
            }
            long now = System.nanoTime();
            for (ConsumerRecord record : records) {
                totalConsumed.incrementAndGet();
                long latencyMicro = Math.max(1, (now - Payloads.sendNanos(record.value())) / 1000);
                if (measuring) {
                    consumedInWindow.incrementAndGet();
                    latencyMicros.recordValue(Math.min(latencyMicro, 120_000_000L));
                }
                if (trackSequences) {
                    boolean dup = consumedSeqs[Payloads.producerId(record.value())]
                            .set(Payloads.seq(record.value()));
                    if (dup) duplicates.incrementAndGet();
                }
            }
            if (now - lastCommitNanos > 2_000_000_000L) {
                consumer.commitSync();
                lastCommitNanos = now;
            }
        }
    }

    // ------------------------------------------------------------------
    // Control and results.
    // ------------------------------------------------------------------

    void setTargetRate(long rate) {
        this.currentTargetRate = rate;
    }

    void beginMeasurement() {
        latencyMicros.reset();
        ackedInWindow.set(0);
        consumedInWindow.set(0);
        measuring = true;
    }

    record WindowResult(long ackedPerSec, long consumedPerSec, Histogram latency, long sendFailures) {}

    WindowResult endMeasurement(long windowSeconds) {
        measuring = false;
        Histogram snapshot = latencyMicros.copy();
        return new WindowResult(
                ackedInWindow.get() / Math.max(1, windowSeconds),
                consumedInWindow.get() / Math.max(1, windowSeconds),
                snapshot,
                sendFailures.get());
    }

    /** Stops producers, flushes them, then waits for consumers to fully drain. */
    long stopProducingAndDrain(long maxWaitSeconds) {
        producing = false;
        for (StreamProducer producer : producers) {
            producer.flush();
        }
        long drainStart = System.nanoTime();
        long deadline = drainStart + maxWaitSeconds * 1_000_000_000L;
        long lastCount = -1;
        long lastChange = System.nanoTime();
        while (System.nanoTime() < deadline) {
            long count = totalConsumed.get();
            if (count != lastCount) {
                lastCount = count;
                lastChange = System.nanoTime();
            } else if (System.nanoTime() - lastChange > 3_000_000_000L && totalConsumed.get() >= totalAcked.get()) {
                break;
            }
            sleep(100);
        }
        return (System.nanoTime() - drainStart) / 1_000_000L;
    }

    record SequenceCheck(long acked, long consumedDistinct, long missing, long duplicates) {
        boolean zeroLoss() {
            return missing == 0;
        }
    }

    SequenceCheck verifySequences() {
        long acked = 0;
        long consumedDistinct = 0;
        long missing = 0;
        for (int p = 0; p < ackedSeqs.length; p++) {
            acked += ackedSeqs[p].cardinality();
            consumedDistinct += consumedSeqs[p].cardinality();
            missing += ackedSeqs[p].countMissingFrom(consumedSeqs[p]);
        }
        return new SequenceCheck(acked, consumedDistinct, missing, duplicates.get());
    }

    long totalAcked() {
        return totalAcked.get();
    }

    long elapsedMs() {
        return (System.nanoTime() - startNanos) / 1_000_000L;
    }

    AtomicLongArray ackedTimeline() {
        return ackedTimeline;
    }

    static void sleep(long ms) {
        try {
            TimeUnit.MILLISECONDS.sleep(ms);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }

    @Override
    public void close() {
        running = false;
        producing = false;
        for (Thread thread : producerThreads) join(thread);
        for (Thread thread : consumerThreads) join(thread);
        producers.forEach(StreamProducer::close);
        consumers.forEach(StreamConsumer::close);
    }

    private static void join(Thread thread) {
        try {
            thread.join(5000);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }
}
