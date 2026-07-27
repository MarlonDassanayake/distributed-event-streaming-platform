package io.streamplatform.protocol.metadata;

import io.streamplatform.protocol.Buffers;
import io.streamplatform.protocol.TopicPartition;
import io.netty.buffer.ByteBuf;
import io.netty.buffer.Unpooled;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.TreeMap;

/**
 * A complete snapshot of cluster metadata: broker list, controller identity and
 * per-partition leadership. The controller is the single writer; it bumps
 * {@code version} on every change and pushes the whole snapshot to all brokers,
 * which persist it. Snapshots are small at this scale, and full-snapshot push is
 * idempotent and self-healing.
 */
public record ClusterMetadata(
        long version,
        int controllerEpoch,
        int controllerId,
        List<BrokerNode> brokers,
        Map<String, List<PartitionMeta>> topics) {

    public static final ClusterMetadata EMPTY =
            new ClusterMetadata(0, 0, -1, List.of(), Map.of());

    public Optional<BrokerNode> broker(int id) {
        return brokers.stream().filter(b -> b.id() == id).findFirst();
    }

    public Optional<PartitionMeta> partition(TopicPartition tp) {
        List<PartitionMeta> parts = topics.get(tp.topic());
        if (parts == null || tp.partition() < 0 || tp.partition() >= parts.size()) return Optional.empty();
        return Optional.of(parts.get(tp.partition()));
    }

    public Optional<BrokerNode> leaderOf(TopicPartition tp) {
        return partition(tp).filter(PartitionMeta::hasLeader).flatMap(p -> broker(p.leaderId()));
    }

    public List<TopicPartition> allPartitions() {
        List<TopicPartition> out = new ArrayList<>();
        topics.forEach((topic, parts) -> parts.forEach(p -> out.add(new TopicPartition(topic, p.partition()))));
        return out;
    }

    public void writeTo(ByteBuf buf) {
        buf.writeLong(version);
        buf.writeInt(controllerEpoch);
        buf.writeInt(controllerId);
        Buffers.writeList(buf, brokers, (b, n) -> n.writeTo(b));
        buf.writeInt(topics.size());
        for (Map.Entry<String, List<PartitionMeta>> e : new TreeMap<>(topics).entrySet()) {
            Buffers.writeString(buf, e.getKey());
            Buffers.writeList(buf, e.getValue(), (b, p) -> p.writeTo(b));
        }
    }

    public static ClusterMetadata readFrom(ByteBuf buf) {
        long version = buf.readLong();
        int controllerEpoch = buf.readInt();
        int controllerId = buf.readInt();
        List<BrokerNode> brokers = Buffers.readList(buf, BrokerNode::readFrom);
        int topicCount = buf.readInt();
        Map<String, List<PartitionMeta>> topics = new TreeMap<>();
        for (int i = 0; i < topicCount; i++) {
            String name = Buffers.readString(buf);
            topics.put(name, Buffers.readList(buf, PartitionMeta::readFrom));
        }
        return new ClusterMetadata(version, controllerEpoch, controllerId, brokers, topics);
    }

    public byte[] toBytes() {
        ByteBuf buf = Unpooled.buffer(256);
        try {
            writeTo(buf);
            byte[] out = new byte[buf.readableBytes()];
            buf.readBytes(out);
            return out;
        } finally {
            buf.release();
        }
    }

    public static ClusterMetadata fromBytes(byte[] bytes) {
        ByteBuf buf = Unpooled.wrappedBuffer(bytes);
        return readFrom(buf);
    }
}
