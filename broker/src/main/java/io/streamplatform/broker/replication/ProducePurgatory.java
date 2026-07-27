package io.streamplatform.broker.replication;

import io.streamplatform.protocol.ErrorCode;
import io.streamplatform.protocol.TopicPartition;

import java.util.Map;
import java.util.Queue;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * Produce requests waiting for their batch to be quorum-replicated. A waiter
 * completes successfully once the partition's high watermark reaches its batch's
 * end offset, fails with NOT_ENOUGH_REPLICAS if that takes longer than the
 * produce timeout, and fails with NOT_LEADER if leadership is lost first —
 * in every case the producer only treats a positive ack as durable.
 */
public final class ProducePurgatory {

    private record Waiter(long requiredEndOffset, long deadlineNanos, CompletableFuture<ErrorCode> future,
                          java.util.concurrent.atomic.AtomicBoolean done) {}

    /** Completes a waiter exactly once (HW-advance, expiry and failAll can race). */
    private void complete(Waiter waiter, ErrorCode error) {
        if (waiter.done().compareAndSet(false, true)) {
            size.decrementAndGet();
            waiter.future().complete(error);
        }
    }

    private final Map<TopicPartition, Queue<Waiter>> waiters = new ConcurrentHashMap<>();
    private final AtomicInteger size = new AtomicInteger();

    public CompletableFuture<ErrorCode> await(TopicPartition tp, long requiredEndOffset, long timeoutMs) {
        CompletableFuture<ErrorCode> future = new CompletableFuture<>();
        waiters.computeIfAbsent(tp, t -> new ConcurrentLinkedQueue<>())
                .add(new Waiter(requiredEndOffset, System.nanoTime() + timeoutMs * 1_000_000L, future,
                        new java.util.concurrent.atomic.AtomicBoolean()));
        size.incrementAndGet();
        return future;
    }

    /**
     * Called whenever a partition's high watermark advances. Scans the whole
     * queue (not just the head): waiters register outside the append lock, so
     * they may sit slightly out of offset order.
     */
    public void onHighWatermark(TopicPartition tp, long highWatermark) {
        Queue<Waiter> queue = waiters.get(tp);
        if (queue == null) return;
        var it = queue.iterator();
        while (it.hasNext()) {
            Waiter w = it.next();
            if (w.requiredEndOffset() <= highWatermark) {
                it.remove();
                complete(w, ErrorCode.NONE);
            }
        }
    }

    /** Fails every waiter for a partition (used on leadership loss). */
    public void failAll(TopicPartition tp, ErrorCode error) {
        Queue<Waiter> queue = waiters.remove(tp);
        if (queue == null) return;
        Waiter w;
        while ((w = queue.poll()) != null) {
            complete(w, error);
        }
    }

    /** Expires waiters past their deadline; run on a fixed cadence. */
    public void expire() {
        long now = System.nanoTime();
        waiters.forEach((tp, queue) -> {
            var it = queue.iterator();
            while (it.hasNext()) {
                Waiter w = it.next();
                if (w.deadlineNanos() < now) {
                    it.remove();
                    complete(w, ErrorCode.NOT_ENOUGH_REPLICAS);
                }
            }
        });
    }

    public int size() {
        return size.get();
    }
}
