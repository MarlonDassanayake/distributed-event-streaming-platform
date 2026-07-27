package io.streamplatform.client;

import io.streamplatform.protocol.ApiKey;
import io.streamplatform.protocol.TopicPartition;
import io.streamplatform.protocol.metadata.BrokerNode;
import io.streamplatform.protocol.metadata.ClusterMetadata;
import io.streamplatform.protocol.msg.Admin;
import io.streamplatform.protocol.msg.ApiMessage;
import io.streamplatform.transport.RequestClient;
import io.netty.channel.EventLoopGroup;
import io.netty.channel.nio.NioEventLoopGroup;
import io.netty.util.concurrent.DefaultThreadFactory;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.net.InetSocketAddress;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;

/**
 * Shared plumbing for the clients: bootstrap connections, a cached cluster
 * metadata view, and one async {@link RequestClient} per broker.
 */
public class ClientBase implements AutoCloseable {

    private static final Logger log = LoggerFactory.getLogger(ClientBase.class);
    protected static final long METADATA_TIMEOUT_MS = 3000;

    protected final EventLoopGroup eventLoopGroup;
    private final List<InetSocketAddress> bootstrap;
    private final Map<InetSocketAddress, RequestClient> clients = new ConcurrentHashMap<>();
    private volatile ClusterMetadata metadata = ClusterMetadata.EMPTY;

    protected ClientBase(String name, List<InetSocketAddress> bootstrap, int ioThreads) {
        this.bootstrap = List.copyOf(bootstrap);
        this.eventLoopGroup = new NioEventLoopGroup(ioThreads, new DefaultThreadFactory(name, true));
    }

    public static List<InetSocketAddress> parseBootstrap(String spec) {
        return List.of(spec.split(",")).stream()
                .map(s -> {
                    String[] hostPort = s.trim().split(":");
                    return new InetSocketAddress(hostPort[0], Integer.parseInt(hostPort[1]));
                })
                .toList();
    }

    public ClusterMetadata metadata() {
        return metadata;
    }

    protected RequestClient clientFor(InetSocketAddress address) {
        return clients.computeIfAbsent(address,
                a -> new RequestClient("client", a.toString(), a, eventLoopGroup));
    }

    protected RequestClient clientFor(BrokerNode node) {
        return clientFor(InetSocketAddress.createUnresolved(node.host(), node.port()));
    }

    protected Optional<BrokerNode> leaderFor(TopicPartition tp) {
        return metadata.leaderOf(tp);
    }

    /**
     * Fetches metadata from every reachable broker in parallel and adopts the
     * freshest view by (controllerEpoch, version). During a network partition a
     * cut-off broker still answers clients with its stale view (e.g. claiming it
     * is still a leader); comparing versions ensures we follow the majority side.
     */
    public ClusterMetadata refreshMetadata() {
        Map<InetSocketAddress, RequestClient> candidates = new java.util.LinkedHashMap<>();
        for (BrokerNode node : metadata.brokers()) {
            RequestClient client = clientFor(node);
            candidates.put(client.address(), client);
        }
        for (InetSocketAddress address : bootstrap) {
            candidates.putIfAbsent(address, clientFor(address));
        }
        List<CompletableFuture<ClusterMetadata>> futures = candidates.values().stream()
                .map(client -> client
                        .send(ApiKey.METADATA, new Admin.MetadataRequest(), METADATA_TIMEOUT_MS)
                        .thenApply(r -> ((Admin.MetadataResponse) r).metadata())
                        .exceptionally(e -> null))
                .toList();
        ClusterMetadata freshest = null;
        for (CompletableFuture<ClusterMetadata> future : futures) {
            ClusterMetadata candidate = future.join();
            if (candidate == null) continue;
            if (freshest == null
                    || candidate.controllerEpoch() > freshest.controllerEpoch()
                    || (candidate.controllerEpoch() == freshest.controllerEpoch()
                        && candidate.version() > freshest.version())) {
                freshest = candidate;
            }
        }
        if (freshest != null) {
            metadata = freshest;
        }
        return metadata;
    }

    protected CompletableFuture<ApiMessage> sendTo(BrokerNode node, ApiKey apiKey, ApiMessage request,
                                                   long timeoutMs) {
        return clientFor(node).send(apiKey, request, timeoutMs);
    }

    @Override
    public void close() {
        clients.values().forEach(RequestClient::close);
        eventLoopGroup.shutdownGracefully(0, 200, java.util.concurrent.TimeUnit.MILLISECONDS);
    }
}
