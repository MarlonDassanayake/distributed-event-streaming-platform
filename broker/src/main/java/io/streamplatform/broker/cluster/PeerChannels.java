package io.streamplatform.broker.cluster;

import io.streamplatform.protocol.metadata.BrokerNode;
import io.streamplatform.transport.RequestClient;
import io.netty.channel.EventLoopGroup;
import io.netty.channel.nio.NioEventLoopGroup;
import io.netty.util.concurrent.DefaultThreadFactory;

import java.net.InetSocketAddress;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;

/** Async request clients from this broker to each peer in the static membership. */
public final class PeerChannels implements AutoCloseable {

    private final int selfId;
    private final Map<Integer, RequestClient> clients = new ConcurrentHashMap<>();
    private final EventLoopGroup group;

    public PeerChannels(int selfId, List<BrokerNode> members) {
        this.selfId = selfId;
        this.group = new NioEventLoopGroup(2, new DefaultThreadFactory("peer-client-" + selfId, true));
        for (BrokerNode member : members) {
            if (member.id() == selfId) continue;
            clients.put(member.id(), new RequestClient(
                    tag(selfId), tag(member.id()),
                    new InetSocketAddress(member.host(), member.port()), group));
        }
    }

    public static String tag(int brokerId) {
        return "broker-" + brokerId;
    }

    /** Null for self or unknown ids. */
    public RequestClient to(int brokerId) {
        return clients.get(brokerId);
    }

    public Map<Integer, RequestClient> all() {
        return clients;
    }

    @Override
    public void close() {
        clients.values().forEach(RequestClient::close);
        group.shutdownGracefully(0, 100, java.util.concurrent.TimeUnit.MILLISECONDS);
    }
}
