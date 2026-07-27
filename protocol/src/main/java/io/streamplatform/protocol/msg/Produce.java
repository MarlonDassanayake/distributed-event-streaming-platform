package io.streamplatform.protocol.msg;

import io.streamplatform.protocol.Buffers;
import io.streamplatform.protocol.ErrorCode;
import io.netty.buffer.ByteBuf;

import java.util.List;

/** Produce RPC: append record batches to partitions of one topic. */
public final class Produce {

    /** Ack immediately after the leader's local append. */
    public static final byte ACKS_LEADER = 1;
    /** Ack only once the batch is replicated on a majority of the replica set. */
    public static final byte ACKS_QUORUM = 2;

    private Produce() {}

    public record PartitionBatch(int partition, byte[] batch) {}

    public record Request(String topic, byte acks, int timeoutMs, List<PartitionBatch> batches)
            implements ApiMessage {

        @Override
        public void writeTo(ByteBuf buf) {
            Buffers.writeString(buf, topic);
            buf.writeByte(acks);
            buf.writeInt(timeoutMs);
            Buffers.writeList(buf, batches, (b, pb) -> {
                b.writeInt(pb.partition());
                Buffers.writeBytes(b, pb.batch());
            });
        }

        public static Request readFrom(ByteBuf buf) {
            return new Request(
                    Buffers.readString(buf),
                    buf.readByte(),
                    buf.readInt(),
                    Buffers.readList(buf, b -> new PartitionBatch(b.readInt(), Buffers.readBytes(b))));
        }
    }

    public record PartitionResult(int partition, ErrorCode error, long baseOffset) {}

    public record Response(List<PartitionResult> results) implements ApiMessage {

        @Override
        public void writeTo(ByteBuf buf) {
            Buffers.writeList(buf, results, (b, r) -> {
                b.writeInt(r.partition());
                b.writeShort(r.error().id);
                b.writeLong(r.baseOffset());
            });
        }

        public static Response readFrom(ByteBuf buf) {
            return new Response(Buffers.readList(buf,
                    b -> new PartitionResult(b.readInt(), ErrorCode.fromId(b.readShort()), b.readLong())));
        }
    }
}
