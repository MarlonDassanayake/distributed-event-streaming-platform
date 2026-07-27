package io.streamplatform.it;

import io.streamplatform.client.ConsumerConfig;
import io.streamplatform.client.ConsumerRecord;
import io.streamplatform.client.StreamAdmin;
import io.streamplatform.client.StreamConsumer;
import io.streamplatform.client.StreamProducer;
import io.streamplatform.client.ProducerConfig;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;

import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.List;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicBoolean;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

/**
 * Consumer-group rebalancing: partitions redistribute automatically as members
 * join and leave, and the group as a whole keeps consuming everything.
 */
class GroupRebalanceIT {

    private static TestCluster cluster;
    private static StreamAdmin admin;
    private static final String TOPIC = "rebalance-topic";

    @BeforeAll
    static void startCluster() {
        cluster = TestCluster.start(3);
        admin = new StreamAdmin(cluster.bootstrap());
        admin.awaitClusterReady(20_000);
        admin.createTopic(TOPIC, 6, 3, 20_000);
    }

    @AfterAll
    static void stopCluster() {
        if (admin != null) admin.close();
        if (cluster != null) cluster.close();
    }

    /** Polls in a background thread so membership stays active while we assert. */
    private static final class PollingConsumer implements AutoCloseable {
        final StreamConsumer consumer;
        final Set<String> seen = ConcurrentHashMap.newKeySet();
        final AtomicBoolean running = new AtomicBoolean(true);
        final Thread thread;

        PollingConsumer(String group) {
            ConsumerConfig config = ConsumerConfig.of(cluster.bootstrap(), group)
                    .withSessionTimeout(3000, 800);
            this.consumer = new StreamConsumer(config);
            this.consumer.subscribe(List.of(TOPIC));
            this.thread = new Thread(() -> {
                while (running.get()) {
                    for (ConsumerRecord record : consumer.poll(300)) {
                        seen.add(new String(record.value(), StandardCharsets.UTF_8));
                    }
                }
            });
            this.thread.setDaemon(true);
            this.thread.start();
        }

        int assignedCount() {
            return consumer.assignment().size();
        }

        @Override
        public void close() {
            running.set(false);
            try {
                thread.join(3000);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
            consumer.close();
        }
    }

    @Test
    void partitionsRebalanceAsMembersJoinAndLeave() {
        String group = "rebalance-group";
        try (PollingConsumer first = new PollingConsumer(group)) {
            await().atMost(Duration.ofSeconds(15)).until(() -> first.assignedCount() == 6);

            try (PollingConsumer second = new PollingConsumer(group)) {
                await().atMost(Duration.ofSeconds(20)).until(
                        () -> first.assignedCount() == 3 && second.assignedCount() == 3);

                // With both members stable, the group must consume everything produced.
                try (StreamProducer producer = new StreamProducer(ProducerConfig.of(cluster.bootstrap()))) {
                    for (int i = 0; i < 600; i++) {
                        producer.send(TOPIC, null, ("r-" + i).getBytes(StandardCharsets.UTF_8));
                    }
                    producer.flush();
                }
                await().atMost(Duration.ofSeconds(20))
                        .until(() -> first.seen.size() + second.seen.size() >= 600);
                assertThat(first.seen).isNotEmpty();
                assertThat(second.seen).isNotEmpty();
            }

            // Second member left: the survivor must take all partitions back.
            await().atMost(Duration.ofSeconds(20)).until(() -> first.assignedCount() == 6);
        }
    }
}
