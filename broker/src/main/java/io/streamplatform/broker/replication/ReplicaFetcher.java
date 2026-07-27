package io.streamplatform.broker.replication;

import io.streamplatform.broker.BrokerConfig;
import io.streamplatform.protocol.ApiKey;
import io.streamplatform.protocol.TopicPartition;
import io.streamplatform.protocol.msg.Fetch;
import io.streamplatform.transport.RequestClient;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.ArrayList;
import java.util.List;
import java.util.Set;
import java.util.concurrent.CopyOnWriteArraySet;

/**
 * Pull-replication loop: one thread per source leader, fetching every partition
 * this broker follows from that leader. The leader long-polls the request when
 * it has no new data, so the loop is quiet at idle and batches naturally under
 * load. Errors (leader deposed, broker down, partition injected by chaos tests)
 * surface as timeouts and the loop backs off until the controller re-points us
 * via a metadata push.
 */
final class ReplicaFetcher {

    private static final Logger log = LoggerFactory.getLogger(ReplicaFetcher.class);

    private final BrokerConfig config;
    private final int leaderId;
    private final RequestClient client;
    private final ReplicaManager replicaManager;
    private final Set<TopicPartition> assigned = new CopyOnWriteArraySet<>();
    private final Thread thread;
    private volatile boolean running = true;

    ReplicaFetcher(BrokerConfig config, int leaderId, RequestClient client, ReplicaManager replicaManager) {
        this.config = config;
        this.leaderId = leaderId;
        this.client = client;
        this.replicaManager = replicaManager;
        this.thread = new Thread(this::run, "replica-fetcher-" + config.brokerId() + "-from-" + leaderId);
        this.thread.setDaemon(true);
    }

    void start() {
        thread.start();
    }

    void assign(Set<TopicPartition> partitions) {
        assigned.retainAll(partitions);
        assigned.addAll(partitions);
    }

    void stop() {
        running = false;
        thread.interrupt();
    }

    private void run() {
        while (running) {
            try {
                List<Fetch.PartitionFetch> entries = new ArrayList<>();
                for (TopicPartition tp : assigned) {
                    long fetchOffset = replicaManager.followerFetchOffset(tp);
                    if (fetchOffset < 0) continue;
                    entries.add(new Fetch.PartitionFetch(tp, fetchOffset,
                            replicaManager.followerLastEpoch(tp), config.replicaMaxBytesPerPartition()));
                }
                if (entries.isEmpty()) {
                    Thread.sleep(50);
                    continue;
                }
                Fetch.Request request = new Fetch.Request(
                        config.brokerId(), config.replicaMaxWaitMs(), 1, entries);
                Fetch.Response response = (Fetch.Response) client
                        .send(ApiKey.FETCH, request, config.replicaMaxWaitMs() + 2000L)
                        .join();
                for (Fetch.PartitionData data : response.partitions()) {
                    if (assigned.contains(data.tp())) {
                        replicaManager.applyFollowerData(data.tp(), data);
                    }
                }
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                return;
            } catch (Exception e) {
                if (!running) return;
                log.debug("Fetch from broker {} failed: {}", leaderId, e.toString());
                try {
                    Thread.sleep(100);
                } catch (InterruptedException ie) {
                    Thread.currentThread().interrupt();
                    return;
                }
            }
        }
    }
}
