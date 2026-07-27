package io.streamplatform.it;

import io.streamplatform.broker.Broker;
import io.streamplatform.broker.BrokerConfig;
import io.streamplatform.protocol.metadata.BrokerNode;
import io.streamplatform.transport.FaultInjector;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.net.ServerSocket;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.stream.Collectors;

/**
 * An in-process cluster of real brokers on loopback ports, with hooks for chaos:
 * abrupt broker kills, restarts, and injected network partitions between
 * brokers (via {@link FaultInjector}, which drops inter-broker traffic exactly
 * like a partitioned network would).
 */
public final class TestCluster implements AutoCloseable {

    private final Path root;
    private final List<BrokerNode> members;
    private final Map<Integer, Broker> brokers = new LinkedHashMap<>();

    private TestCluster(Path root, List<BrokerNode> members) {
        this.root = root;
        this.members = members;
    }

    public static TestCluster start(int size) {
        FaultInjector.healAll();
        try {
            Path root = Files.createTempDirectory("cluster-it-");
            List<BrokerNode> members = new ArrayList<>();
            List<ServerSocket> sockets = new ArrayList<>();
            for (int id = 1; id <= size; id++) {
                ServerSocket socket = new ServerSocket(0);
                sockets.add(socket);
                members.add(new BrokerNode(id, "127.0.0.1", socket.getLocalPort()));
            }
            for (ServerSocket socket : sockets) {
                socket.close();
            }
            TestCluster cluster = new TestCluster(root, List.copyOf(members));
            for (BrokerNode member : members) {
                cluster.startBroker(member.id());
            }
            return cluster;
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }

    public void startBroker(int id) {
        if (brokers.containsKey(id)) throw new IllegalStateException("Broker " + id + " already running");
        BrokerNode member = members.stream().filter(m -> m.id() == id).findFirst().orElseThrow();
        BrokerConfig config = BrokerConfig.forTests(id, member.port(), -1,
                root.resolve("broker-" + id), members);
        Broker broker = new Broker(config, false);
        broker.start();
        brokers.put(id, broker);
    }

    /** Simulated crash: no flush, no goodbyes. */
    public void killBroker(int id) {
        Broker broker = brokers.remove(id);
        if (broker != null) {
            broker.shutdownAbruptly();
        }
    }

    /** Blocks all traffic between two brokers, both directions. */
    public void partition(int brokerA, int brokerB) {
        FaultInjector.partition("broker-" + brokerA, "broker-" + brokerB);
    }

    /** Isolates one broker from every other broker (clients still reach it). */
    public void isolate(int brokerId) {
        for (BrokerNode member : members) {
            if (member.id() != brokerId) {
                FaultInjector.partition("broker-" + brokerId, "broker-" + member.id());
            }
        }
    }

    public void healAllPartitions() {
        FaultInjector.healAll();
    }

    public Broker broker(int id) {
        return brokers.get(id);
    }

    public Map<Integer, Broker> brokers() {
        return brokers;
    }

    public List<BrokerNode> members() {
        return members;
    }

    public String bootstrap() {
        return members.stream()
                .map(m -> m.host() + ":" + m.port())
                .collect(Collectors.joining(","));
    }

    @Override
    public void close() {
        FaultInjector.healAll();
        for (Broker broker : brokers.values()) {
            try {
                broker.close();
            } catch (Exception ignored) {
                // Best effort.
            }
        }
        brokers.clear();
        deleteRecursively(root);
    }

    private static void deleteRecursively(Path path) {
        try (var walk = Files.walk(path)) {
            walk.sorted(java.util.Comparator.reverseOrder()).forEach(p -> {
                try {
                    Files.deleteIfExists(p);
                } catch (IOException ignored) {
                    // Best effort.
                }
            });
        } catch (IOException ignored) {
            // Best effort.
        }
    }
}
