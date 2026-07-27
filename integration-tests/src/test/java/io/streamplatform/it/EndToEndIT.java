package io.streamplatform.it;

import io.streamplatform.client.ConsumerConfig;
import io.streamplatform.client.ConsumerRecord;
import io.streamplatform.client.StreamAdmin;
import io.streamplatform.client.StreamConsumer;
import io.streamplatform.client.StreamProducer;
import io.streamplatform.client.ProducerConfig;
import io.streamplatform.client.RecordMetadata;
import io.streamplatform.protocol.TopicPartition;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;

import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.concurrent.CompletableFuture;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * End-to-end integration tests over a real (in-process) 3-broker cluster:
 * produce with quorum acks, replicate, consume via a group, replay from an
 * arbitrary offset, and resume from committed offsets.
 */
class EndToEndIT {

    private static TestCluster cluster;
    private static StreamAdmin admin;

    @BeforeAll
    static void startCluster() {
        cluster = TestCluster.start(3);
        admin = new StreamAdmin(cluster.bootstrap());
        admin.awaitClusterReady(20_000);
    }

    @AfterAll
    static void stopCluster() {
        if (admin != null) admin.close();
        if (cluster != null) cluster.close();
    }

    @Test
    void produceReplicateConsume() throws Exception {
        String topic = "e2e-basic";
        admin.createTopic(topic, 3, 3, 20_000);

        int total = 5000;
        try (StreamProducer producer = new StreamProducer(ProducerConfig.of(cluster.bootstrap()))) {
            List<CompletableFuture<RecordMetadata>> acks = new ArrayList<>();
            for (int i = 0; i < total; i++) {
                acks.add(producer.send(topic, ("k" + i).getBytes(StandardCharsets.UTF_8),
                        ("v" + i).getBytes(StandardCharsets.UTF_8)));
            }
            producer.flush();
            for (CompletableFuture<RecordMetadata> ack : acks) {
                assertThat(ack).isCompleted();
                assertThat(ack.get().offset()).isGreaterThanOrEqualTo(0);
            }
        }

        Set<String> seen = new HashSet<>();
        try (StreamConsumer consumer = new StreamConsumer(ConsumerConfig.of(cluster.bootstrap(), "e2e-group"))) {
            consumer.subscribe(List.of(topic));
            long deadline = System.nanoTime() + 30_000_000_000L;
            while (seen.size() < total && System.nanoTime() < deadline) {
                for (ConsumerRecord record : consumer.poll(500)) {
                    seen.add(new String(record.value(), StandardCharsets.UTF_8));
                }
            }
            assertThat(seen).hasSize(total);
            assertThat(consumer.commitSync()).isTrue();
        }
    }

    @Test
    void replayFromArbitraryOffset() {
        String topic = "e2e-replay";
        admin.createTopic(topic, 1, 3, 20_000);

        int total = 100;
        try (StreamProducer producer = new StreamProducer(ProducerConfig.of(cluster.bootstrap()))) {
            for (int i = 0; i < total; i++) {
                producer.send(topic, null, ("r" + i).getBytes(StandardCharsets.UTF_8));
            }
            producer.flush();
        }

        TopicPartition tp = new TopicPartition(topic, 0);
        try (StreamConsumer consumer = new StreamConsumer(ConsumerConfig.of(cluster.bootstrap(), "e2e-replayer"))) {
            consumer.assign(List.of(tp));
            consumer.seek(tp, 40);
            List<ConsumerRecord> replayed = new ArrayList<>();
            long deadline = System.nanoTime() + 15_000_000_000L;
            while (replayed.size() < total - 40 && System.nanoTime() < deadline) {
                replayed.addAll(consumer.poll(500));
            }
            assertThat(replayed).hasSize(total - 40);
            assertThat(replayed.getFirst().offset()).isEqualTo(40);
            assertThat(new String(replayed.getFirst().value(), StandardCharsets.UTF_8)).isEqualTo("r40");
        }
    }

    @Test
    void committedOffsetsSurviveConsumerRestart() {
        String topic = "e2e-resume";
        admin.createTopic(topic, 1, 3, 20_000);

        try (StreamProducer producer = new StreamProducer(ProducerConfig.of(cluster.bootstrap()))) {
            for (int i = 0; i < 50; i++) {
                producer.send(topic, null, ("a" + i).getBytes(StandardCharsets.UTF_8));
            }
            producer.flush();
        }

        String group = "e2e-resume-group";
        int firstRun = consumeCount(topic, group, 50);
        assertThat(firstRun).isEqualTo(50);

        try (StreamProducer producer = new StreamProducer(ProducerConfig.of(cluster.bootstrap()))) {
            for (int i = 0; i < 30; i++) {
                producer.send(topic, null, ("b" + i).getBytes(StandardCharsets.UTF_8));
            }
            producer.flush();
        }

        // A fresh consumer in the same group must resume where the first left off.
        List<ConsumerRecord> second = new ArrayList<>();
        try (StreamConsumer consumer = new StreamConsumer(ConsumerConfig.of(cluster.bootstrap(), group))) {
            consumer.subscribe(List.of(topic));
            long deadline = System.nanoTime() + 15_000_000_000L;
            while (second.size() < 30 && System.nanoTime() < deadline) {
                second.addAll(consumer.poll(500));
            }
        }
        assertThat(second).hasSize(30);
        assertThat(new String(second.getFirst().value(), StandardCharsets.UTF_8)).startsWith("b");
    }

    private int consumeCount(String topic, String group, int expected) {
        try (StreamConsumer consumer = new StreamConsumer(ConsumerConfig.of(cluster.bootstrap(), group))) {
            consumer.subscribe(List.of(topic));
            int count = 0;
            long deadline = System.nanoTime() + 15_000_000_000L;
            while (count < expected && System.nanoTime() < deadline) {
                count += consumer.poll(500).size();
            }
            consumer.commitSync();
            return count;
        }
    }
}
