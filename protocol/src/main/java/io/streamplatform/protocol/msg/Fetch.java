package io.streamplatform.protocol.msg;

import io.streamplatform.protocol.Buffers;
import io.streamplatform.protocol.ErrorCode;
import io.streamplatform.protocol.TopicPartition;
import io.netty.buffer.ByteBuf;

import java.util.List;

/**
 * Fetch RPC, used both by consumers (replicaId = -1, served up to the high
 * watermark) and by replicating followers (replicaId = broker id, served up to
 * the leader's log end offset). Supports long-polling via maxWaitMs/minBytes.
 *
 * <p>Followers send their last fetched leader epoch; if the leader detects the
 * follower's log has diverged (a stale epoch), it answers DIVERGING_EPOCH with
 * the offset the follower must truncate to.
 */
public final class Fetch {

    public static final int CONSUMER_REPLICA_ID = -1;

    private Fetch() {}

    public record PartitionFetch(TopicPartition tp, long fetchOffset, int lastFetchedEpoch, int maxBytes) {}

    public record Request(int replicaId, int maxWaitMs, int minBytes, List<PartitionFetch> partitions)
            implements ApiMessage {

        public boolean fromFollower() {
            return replicaId >= 0;
        }

        @Override
        public void writeTo(ByteBuf buf) {
            buf.writeInt(replicaId);
            buf.writeInt(maxWaitMs);
            buf.writeInt(minBytes);
            Buffers.writeList(buf, partitions, (b, p) -> {
                p.tp().writeTo(b);
                b.writeLong(p.fetchOffset());
                b.writeInt(p.lastFetchedEpoch());
                b.writeInt(p.maxBytes());
            });
        }

        public static Request readFrom(ByteBuf buf) {
            return new Request(buf.readInt(), buf.readInt(), buf.readInt(),
                    Buffers.readList(buf, b -> new PartitionFetch(
                            TopicPartition.readFrom(b), b.readLong(), b.readInt(), b.readInt())));
        }
    }

    public record PartitionData(
            TopicPartition tp,
            ErrorCode error,
            long highWatermark,
            long logStartOffset,
            long divergentEndOffset,
            byte[] batches) {}

    public record Response(List<PartitionData> partitions) implements ApiMessage {

        @Override
        public void writeTo(ByteBuf buf) {
            Buffers.writeList(buf, partitions, (b, p) -> {
                p.tp().writeTo(b);
                b.writeShort(p.error().id);
                b.writeLong(p.highWatermark());
                b.writeLong(p.logStartOffset());
                b.writeLong(p.divergentEndOffset());
                Buffers.writeBytes(b, p.batches());
            });
        }

        public static Response readFrom(ByteBuf buf) {
            return new Response(Buffers.readList(buf, b -> new PartitionData(
                    TopicPartition.readFrom(b), ErrorCode.fromId(b.readShort()),
                    b.readLong(), b.readLong(), b.readLong(), Buffers.readBytes(b))));
        }
    }
}
