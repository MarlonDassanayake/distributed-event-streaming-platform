package io.streamplatform.client;

import io.streamplatform.protocol.ApiKey;
import io.streamplatform.protocol.ErrorCode;
import io.streamplatform.protocol.TopicPartition;
import io.streamplatform.protocol.metadata.BrokerNode;
import io.streamplatform.protocol.metadata.PartitionMeta;
import io.streamplatform.protocol.msg.Produce;
import io.streamplatform.protocol.record.RecordBatchBuilder;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Deque;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.Semaphore;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;

/**
 * Asynchronous batching producer. {@code send()} appends to an in-memory batch
 * per partition; a background sender drains sealed batches (full, or older than
 * {@code lingerMs}) to partition leaders with a bounded number of in-flight
 * requests per broker. Total buffered bytes are capped: when producers outrun
 * the cluster, {@code send()} blocks — backpressure — rather than queueing
 * without bound. Retriable failures (leader moved, broker down, timeout)
 * trigger a metadata refresh and re-send until the delivery timeout, giving
 * at-least-once delivery.
 */
public final class StreamProducer extends ClientBase {

    private static final Logger log = LoggerFactory.getLogger(StreamProducer.class);
    private static final int RECORD_OVERHEAD_BYTES = 16;

    private final ProducerConfig config;
    private final Map<TopicPartition, Deque<ProducerBatch>> queues = new ConcurrentHashMap<>();
    private final Map<Integer, AtomicInteger> inFlightPerBroker = new ConcurrentHashMap<>();
    private final Semaphore bufferPermits;
    private final AtomicLong outstandingBatches = new AtomicLong();
    private final AtomicInteger roundRobin = new AtomicInteger();
    private final Thread sender;
    private volatile boolean metadataDirty = true;
    private volatile long lastMetadataRefreshNanos;
    private volatile boolean closed;

    private static final class ProducerBatch {
        final TopicPartition tp;
        final RecordBatchBuilder builder = new RecordBatchBuilder();
        final List<CompletableFuture<RecordMetadata>> futures = new ArrayList<>();
        final long deadlineNanos;
        long acquiredBytes;
        long readyAtNanos;
        byte[] wireBytes;

        ProducerBatch(TopicPartition tp, long lingerMs, long deliveryTimeoutMs) {
            this.tp = tp;
            long now = System.nanoTime();
            this.readyAtNanos = now + lingerMs * 1_000_000L;
            this.deadlineNanos = now + deliveryTimeoutMs * 1_000_000L;
        }

        byte[] wire() {
            if (wireBytes == null) {
                wireBytes = builder.build(System.currentTimeMillis());
            }
            return wireBytes;
        }
    }

    public StreamProducer(ProducerConfig config) {
        super("stream-producer", config.bootstrap(), 2);
        this.config = config;
        this.bufferPermits = new Semaphore(
                (int) Math.min(Integer.MAX_VALUE, config.bufferMemoryBytes()));
        this.sender = new Thread(this::senderLoop, "stream-producer-sender");
        this.sender.setDaemon(true);
        this.sender.start();
    }

    /** Appends one record; the future completes when the record is acknowledged. */
    public CompletableFuture<RecordMetadata> send(String topic, byte[] key, byte[] value) {
        if (closed) return CompletableFuture.failedFuture(new IllegalStateException("producer closed"));
        List<PartitionMeta> partitions = metadata().topics().get(topic);
        if (partitions == null) {
            refreshMetadata();
            partitions = metadata().topics().get(topic);
            if (partitions == null) {
                return CompletableFuture.failedFuture(
                        new IllegalArgumentException("Unknown topic: " + topic));
            }
        }
        int partition = key == null
                ? Math.floorMod(roundRobin.getAndIncrement(), partitions.size())
                : Math.floorMod(java.util.Arrays.hashCode(key), partitions.size());
        int cost = (key == null ? 0 : key.length) + (value == null ? 0 : value.length) + RECORD_OVERHEAD_BYTES;
        try {
            if (!bufferPermits.tryAcquire(cost, config.maxBlockMs(), TimeUnit.MILLISECONDS)) {
                return CompletableFuture.failedFuture(
                        new TimeoutException("Producer buffer full for " + config.maxBlockMs() + "ms"));
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            return CompletableFuture.failedFuture(e);
        }
        TopicPartition tp = new TopicPartition(topic, partition);
        CompletableFuture<RecordMetadata> future = new CompletableFuture<>();
        Deque<ProducerBatch> queue = queues.computeIfAbsent(tp, t -> new ArrayDeque<>());
        synchronized (queue) {
            ProducerBatch tail = queue.peekLast();
            if (tail == null || tail.wireBytes != null
                    || tail.builder.sizeBytes() + cost > config.batchSizeBytes()) {
                tail = new ProducerBatch(tp, config.lingerMs(), config.deliveryTimeoutMs());
                queue.addLast(tail);
                outstandingBatches.incrementAndGet();
            }
            tail.builder.append(key, value);
            tail.acquiredBytes += cost;
            tail.futures.add(future);
        }
        return future;
    }

    // ------------------------------------------------------------------
    // Sender.
    // ------------------------------------------------------------------

    private void senderLoop() {
        while (!closed || outstandingBatches.get() > 0) {
            try {
                maybeRefreshMetadata();
                if (!drainOnce()) {
                    TimeUnit.MILLISECONDS.sleep(1);
                }
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                return;
            } catch (Exception e) {
                log.warn("Sender error", e);
            }
        }
    }

    private void maybeRefreshMetadata() {
        if (!metadataDirty) return;
        long now = System.nanoTime();
        if (now - lastMetadataRefreshNanos < 200_000_000L) return;
        lastMetadataRefreshNanos = now;
        refreshMetadata();
        metadataDirty = false;
    }

    /** Collects one ready batch per partition, grouped per leader, and sends. Returns true if anything was sent. */
    private boolean drainOnce() {
        long now = System.nanoTime();
        // (broker, topic) -> batches for that request.
        Map<BrokerNode, Map<String, List<ProducerBatch>>> perBroker = new HashMap<>();
        for (Map.Entry<TopicPartition, Deque<ProducerBatch>> e : queues.entrySet()) {
            Deque<ProducerBatch> queue = e.getValue();
            ProducerBatch head;
            synchronized (queue) {
                head = queue.peekFirst();
                if (head == null) continue;
                boolean ready = closed
                        || head.wireBytes != null
                        || head.builder.sizeBytes() >= config.batchSizeBytes()
                        || now >= head.readyAtNanos;
                if (!ready) continue;
                if (now > head.deadlineNanos) {
                    queue.pollFirst();
                    expireBatch(head);
                    continue;
                }
                BrokerNode leader = leaderFor(e.getKey()).orElse(null);
                if (leader == null) {
                    metadataDirty = true;
                    continue;
                }
                AtomicInteger inFlight = inFlightPerBroker.computeIfAbsent(leader.id(), k -> new AtomicInteger());
                if (inFlight.get() >= config.maxInFlightPerBroker()) continue;
                queue.pollFirst();
                perBroker.computeIfAbsent(leader, b -> new HashMap<>())
                        .computeIfAbsent(e.getKey().topic(), t -> new ArrayList<>())
                        .add(head);
            }
        }
        if (perBroker.isEmpty()) return false;
        perBroker.forEach((broker, byTopic) -> byTopic.forEach((topic, batches) -> sendRequest(broker, topic, batches)));
        return true;
    }

    private void sendRequest(BrokerNode broker, String topic, List<ProducerBatch> batches) {
        AtomicInteger inFlight = inFlightPerBroker.computeIfAbsent(broker.id(), k -> new AtomicInteger());
        inFlight.incrementAndGet();
        List<Produce.PartitionBatch> wire = batches.stream()
                .map(b -> new Produce.PartitionBatch(b.tp.partition(), b.wire()))
                .toList();
        Produce.Request request = new Produce.Request(topic, config.acks(), config.requestTimeoutMs(), wire);
        sendTo(broker, ApiKey.PRODUCE, request, config.requestTimeoutMs() + 2000L)
                .whenComplete((response, error) -> {
                    inFlight.decrementAndGet();
                    if (error != null) {
                        for (ProducerBatch batch : batches) retryOrExpire(batch);
                        metadataDirty = true;
                        return;
                    }
                    Map<Integer, Produce.PartitionResult> results = new HashMap<>();
                    for (Produce.PartitionResult r : ((Produce.Response) response).results()) {
                        results.put(r.partition(), r);
                    }
                    for (ProducerBatch batch : batches) {
                        Produce.PartitionResult result = results.get(batch.tp.partition());
                        if (result == null || result.error().retriable()) {
                            retryOrExpire(batch);
                            if (result == null || result.error() == ErrorCode.NOT_LEADER) metadataDirty = true;
                        } else if (result.error() != ErrorCode.NONE) {
                            failBatch(batch, new ProduceException(batch.tp, result.error()));
                        } else {
                            completeBatch(batch, result.baseOffset());
                        }
                    }
                });
    }

    private void completeBatch(ProducerBatch batch, long baseOffset) {
        for (int i = 0; i < batch.futures.size(); i++) {
            batch.futures.get(i).complete(
                    new RecordMetadata(batch.tp.topic(), batch.tp.partition(), baseOffset + i));
        }
        releaseBatch(batch);
    }

    private void retryOrExpire(ProducerBatch batch) {
        if (System.nanoTime() > batch.deadlineNanos) {
            expireBatch(batch);
            return;
        }
        Deque<ProducerBatch> queue = queues.computeIfAbsent(batch.tp, t -> new ArrayDeque<>());
        synchronized (queue) {
            queue.addFirst(batch); // Preserve original send order on retry.
        }
    }

    private void expireBatch(ProducerBatch batch) {
        failBatch(batch, new TimeoutException(
                "Batch for " + batch.tp + " expired after " + config.deliveryTimeoutMs() + "ms"));
    }

    private void failBatch(ProducerBatch batch, Exception cause) {
        for (CompletableFuture<RecordMetadata> future : batch.futures) {
            future.completeExceptionally(cause);
        }
        releaseBatch(batch);
    }

    private void releaseBatch(ProducerBatch batch) {
        bufferPermits.release((int) batch.acquiredBytes);
        outstandingBatches.decrementAndGet();
    }

    /** Blocks until every buffered record has been acknowledged or failed. */
    public void flush() {
        while (outstandingBatches.get() > 0) {
            try {
                TimeUnit.MILLISECONDS.sleep(2);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                return;
            }
        }
    }

    @Override
    public void close() {
        closed = true;
        flush();
        try {
            sender.join(2000);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
        super.close();
    }

    /** A produce failure the producer will not retry. */
    public static final class ProduceException extends RuntimeException {
        public ProduceException(TopicPartition tp, ErrorCode error) {
            super("Produce to " + tp + " failed: " + error);
        }
    }
}
