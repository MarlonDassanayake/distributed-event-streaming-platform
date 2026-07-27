package io.streamplatform.protocol.metadata;

import io.streamplatform.protocol.Buffers;
import io.netty.buffer.ByteBuf;

import java.util.List;

/**
 * Leadership state for one partition: the current leader (-1 while offline), the
 * fencing epoch of that leadership, and the full replica set.
 */
public record PartitionMeta(int partition, int leaderId, int leaderEpoch, List<Integer> replicas) {

    public boolean hasLeader() {
        return leaderId >= 0;
    }

    public PartitionMeta withLeader(int newLeaderId, int newEpoch) {
        return new PartitionMeta(partition, newLeaderId, newEpoch, replicas);
    }

    public void writeTo(ByteBuf buf) {
        buf.writeInt(partition);
        buf.writeInt(leaderId);
        buf.writeInt(leaderEpoch);
        Buffers.writeList(buf, replicas, (b, r) -> b.writeInt(r));
    }

    public static PartitionMeta readFrom(ByteBuf buf) {
        return new PartitionMeta(buf.readInt(), buf.readInt(), buf.readInt(),
                Buffers.readList(buf, ByteBuf::readInt));
    }
}
