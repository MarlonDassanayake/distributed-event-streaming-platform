package io.streamplatform.it;

import io.streamplatform.client.ConsumerConfig;
import io.streamplatform.client.ConsumerRecord;
import io.streamplatform.client.StreamAdmin;
import io.streamplatform.client.StreamConsumer;
import io.streamplatform.client.StreamProducer;
import io.streamplatform.client.ProducerConfig;
import io.streamplatform.protocol.TopicPartition;
import io.streamplatform.protocol.metadata.ClusterMetadata;
import io.streamplatform.protocol.metadata.PartitionMeta;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.List;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;

import java.util.HashSet;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

/**
 * Fault-injection tests. The invariant under every fault we inject — broker
 * crash under load, network partition isolating a leader, controller loss —
 * is that <b>no acknowledged record is ever lost</b> (at-least-once delivery:
 * duplicates are allowed, silence is not) and the cluster returns to a healthy,
 * serving state.
 */
class ChaosIT {

    private TestCluster cluster;
    private StreamAdmin admin;

    @BeforeEach
    void startCluster() {
        cluster = TestCluster.start(3);
        admin = new StreamAdmin(cluster.bootstrap());
        admin.awaitClusterReady(20_000);
    }

    @AfterEach
    void stopCluster() {
        if (admin != null) admin.close();
        if (cluster != null) cluster.close();
    }

    /** A producer that hammers a topic and records exactly which values were acked. */
    private static final class LoadProducer implements AutoCloseable {
        final StreamProducer producer;
        final Set<String> acked = ConcurrentHashMap.newKeySet();
        final AtomicLong counter = new AtomicLong();
        final AtomicBoolean running = new AtomicBoolean(true);
        final Thread thread;

        LoadProducer(String bootstrap, String topic) {
            this.producer = new StreamProducer(ProducerConfig.of(bootstrap));
            this.thread = new Thread(() -> {
                while (running.get()) {
                    String value = "m-" + counter.incrementAndGet();
                    producer.send(topic, null, value.getBytes(StandardCharsets.UTF_8))
                            .whenComplete((meta, err) -> {
                                if (err == null) acked.add(value);
                            });
                    if (counter.get() % 200 == 0) {
                        sleep(1); // ~mild pacing so the test is not pure backpressure.
                    }
                }
            }, "load-producer");
            this.thread.setDaemon(true);
        }

        void start() {
            thread.start();
        }

        void stopAndDrain() throws InterruptedException {
            running.set(false);
            thread.join(5000);
            producer.flush();
        }

        @Override
        public void close() {
            producer.close();
        }

        private static void sleep(long ms) {
            try {
                Thread.sleep(ms);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
        }
    }

    private Set<String> consumeAll(String topic, String group, int atLeast) {
        Set<String> seen = ConcurrentHashMap.newKeySet();
        try (StreamConsumer consumer = new StreamConsumer(ConsumerConfig.of(cluster.bootstrap(), group))) {
            consumer.subscribe(List.of(topic));
            long idleDeadline = System.nanoTime() + 10_000_000_000L;
            long hardDeadline = System.nanoTime() + 90_000_000_000L;
            while (System.nanoTime() < hardDeadline) {
                List<ConsumerRecord> records = consumer.poll(500);
                for (ConsumerRecord record : records) {
                    seen.add(new String(record.value(), StandardCharsets.UTF_8));
                }
                if (!records.isEmpty()) {
                    idleDeadline = System.nanoTime() + 10_000_000_000L;
                } else if (seen.size() >= atLeast && System.nanoTime() > idleDeadline) {
                    break;
                }
            }
        }
        return seen;
    }

    /** O(n) acked-minus-consumed (AssertJ's containsAll is quadratic on sets this large). */
    private static Set<String> missingFrom(Set<String> acked, Set<String> consumed) {
        Set<String> missing = new HashSet<>(acked);
        missing.removeAll(consumed);
        return missing;
    }

    /**
     * The freshest metadata any live broker holds. An isolated broker keeps its
     * stale view (it still thinks it leads), so tests must judge cluster state
     * by the highest (controllerEpoch, version).
     */
    private ClusterMetadata freshestMetadata() {
        return cluster.brokers().values().stream()
                .map(b -> b.currentMetadata())
                .max(java.util.Comparator
                        .comparingInt(ClusterMetadata::controllerEpoch)
                        .thenComparingLong(ClusterMetadata::version))
                .orElseThrow();
    }

    private int leaderOf(String topic, int partition) {
        PartitionMeta pm = freshestMetadata().partition(new TopicPartition(topic, partition)).orElse(null);
        return pm != null && pm.hasLeader() ? pm.leaderId() : -1;
    }

    @Test
    void brokerCrashUnderLoadLosesNoAckedData() throws Exception {
        String topic = "chaos-crash";
        admin.createTopic(topic, 3, 3, 20_000);

        try (LoadProducer load = new LoadProducer(cluster.bootstrap(), topic)) {
            load.start();
            await().atMost(Duration.ofSeconds(15)).until(() -> load.acked.size() > 2000);

            int victim = leaderOf(topic, 0);
            assertThat(victim).isPositive();
            cluster.killBroker(victim);

            // The cluster must fail over and keep accepting acked writes.
            int ackedAtKill = load.acked.size();
            await().atMost(Duration.ofSeconds(20))
                    .until(() -> load.acked.size() > ackedAtKill + 2000);
            await().atMost(Duration.ofSeconds(20)).until(() -> {
                int leader = leaderOf(topic, 0);
                return leader > 0 && leader != victim;
            });

            load.stopAndDrain();

            Set<String> consumed = consumeAll(topic, "chaos-crash-check", load.acked.size());
            assertThat(missingFrom(load.acked, consumed)).isEmpty();
        }
    }

    @Test
    void networkPartitionFencesLeaderAndPreservesAckedData() throws Exception {
        String topic = "chaos-partition";
        admin.createTopic(topic, 1, 3, 20_000);
        int oldLeader = leaderOf(topic, 0);
        assertThat(oldLeader).isPositive();

        try (LoadProducer load = new LoadProducer(cluster.bootstrap(), topic)) {
            load.start();
            await().atMost(Duration.ofSeconds(15)).until(() -> load.acked.size() > 1000);

            // Cut the leader off from both peers. Clients can still reach it, but
            // without a quorum (and with its lease expiring) it must stop acking.
            cluster.isolate(oldLeader);

            await().atMost(Duration.ofSeconds(20)).until(() -> {
                int leader = leaderOf(topic, 0);
                return leader > 0 && leader != oldLeader;
            });
            int ackedAfterFailover = load.acked.size();
            await().atMost(Duration.ofSeconds(20))
                    .until(() -> load.acked.size() > ackedAfterFailover + 1000);

            // Heal: the deposed leader must rejoin as follower and converge.
            cluster.healAllPartitions();
            await().atMost(Duration.ofSeconds(15)).until(() -> {
                PartitionMeta pm = cluster.broker(oldLeader).currentMetadata()
                        .partition(new TopicPartition(topic, 0)).orElse(null);
                return pm != null && pm.hasLeader() && pm.leaderId() != oldLeader;
            });

            load.stopAndDrain();

            Set<String> consumed = consumeAll(topic, "chaos-partition-check", load.acked.size());
            assertThat(missingFrom(load.acked, consumed)).isEmpty();
        }
    }

    @Test
    void controllerCrashElectsNewControllerAndClusterKeepsServing() throws Exception {
        int controllerId = cluster.brokers().values().stream()
                .filter(b -> b.isController())
                .findFirst().orElseThrow().config().brokerId();

        cluster.killBroker(controllerId);

        await().atMost(Duration.ofSeconds(15)).until(() ->
                cluster.brokers().values().stream().anyMatch(b -> b.isController()));

        // The surviving cluster must still create topics and serve traffic end to end.
        String topic = "chaos-post-controller";
        admin.createTopic(topic, 2, 2, 20_000);
        try (LoadProducer load = new LoadProducer(cluster.bootstrap(), topic)) {
            load.start();
            await().atMost(Duration.ofSeconds(15)).until(() -> load.acked.size() > 500);
            load.stopAndDrain();
            Set<String> consumed = consumeAll(topic, "chaos-controller-check", load.acked.size());
            assertThat(missingFrom(load.acked, consumed)).isEmpty();
        }
    }

    @Test
    void crashedBrokerRecoversLogAndRejoinsAsFollower() throws Exception {
        String topic = "chaos-restart";
        admin.createTopic(topic, 1, 3, 20_000);
        int firstLeader = leaderOf(topic, 0);

        try (LoadProducer load = new LoadProducer(cluster.bootstrap(), topic)) {
            load.start();
            await().atMost(Duration.ofSeconds(15)).until(() -> load.acked.size() > 1000);
            cluster.killBroker(firstLeader);
            await().atMost(Duration.ofSeconds(20)).until(() -> {
                int leader = leaderOf(topic, 0);
                return leader > 0 && leader != firstLeader;
            });
            int ackedAfterFailover = load.acked.size();
            await().atMost(Duration.ofSeconds(20))
                    .until(() -> load.acked.size() > ackedAfterFailover + 1000);

            // Restart the crashed broker: it must recover its log from disk,
            // truncate any divergent suffix, and catch back up as a follower.
            cluster.startBroker(firstLeader);
            int currentLeader = leaderOf(topic, 0);
            await().atMost(Duration.ofSeconds(20)).until(() -> {
                var restarted = cluster.broker(firstLeader);
                var leaderLog = cluster.broker(currentLeader);
                return restarted.currentMetadata().version() > 0
                        && leaderLog.isLeader(new TopicPartition(topic, 0));
            });

            load.stopAndDrain();

            // Now kill the current leader; the survivors (including the restarted
            // broker) must still hold every acked record.
            cluster.killBroker(currentLeader);
            await().atMost(Duration.ofSeconds(20)).until(() -> {
                int leader = leaderOf(topic, 0);
                return leader > 0 && leader != currentLeader;
            });

            Set<String> consumed = consumeAll(topic, "chaos-restart-check", load.acked.size());
            assertThat(missingFrom(load.acked, consumed)).isEmpty();
        }
    }
}
