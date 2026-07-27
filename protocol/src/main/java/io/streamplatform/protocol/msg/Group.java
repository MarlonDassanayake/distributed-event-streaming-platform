package io.streamplatform.protocol.msg;

import io.streamplatform.protocol.Buffers;
import io.streamplatform.protocol.ErrorCode;
import io.streamplatform.protocol.TopicPartition;
import io.netty.buffer.ByteBuf;

import java.util.List;

/**
 * Consumer-group RPCs. The group coordinator (the leader of the internal
 * {@code __offsets} partition the group hashes to) performs server-side
 * assignment: JoinGroup blocks until the rebalance completes and returns the
 * member's partition assignment together with the new generation.
 */
public final class Group {

    private Group() {}

    public record JoinRequest(String group, String memberId, int sessionTimeoutMs,
                              int rebalanceTimeoutMs, List<String> topics) implements ApiMessage {
        @Override
        public void writeTo(ByteBuf buf) {
            Buffers.writeString(buf, group);
            Buffers.writeString(buf, memberId);
            buf.writeInt(sessionTimeoutMs);
            buf.writeInt(rebalanceTimeoutMs);
            Buffers.writeList(buf, topics, Buffers::writeString);
        }

        public static JoinRequest readFrom(ByteBuf buf) {
            return new JoinRequest(Buffers.readString(buf), Buffers.readString(buf),
                    buf.readInt(), buf.readInt(), Buffers.readList(buf, Buffers::readString));
        }
    }

    public record JoinResponse(ErrorCode error, int generation, String memberId,
                               List<TopicPartition> assignment) implements ApiMessage {
        @Override
        public void writeTo(ByteBuf buf) {
            buf.writeShort(error.id);
            buf.writeInt(generation);
            Buffers.writeString(buf, memberId);
            Buffers.writeList(buf, assignment, (b, tp) -> tp.writeTo(b));
        }

        public static JoinResponse readFrom(ByteBuf buf) {
            return new JoinResponse(ErrorCode.fromId(buf.readShort()), buf.readInt(),
                    Buffers.readString(buf), Buffers.readList(buf, TopicPartition::readFrom));
        }
    }

    public record HeartbeatRequest(String group, String memberId, int generation) implements ApiMessage {
        @Override
        public void writeTo(ByteBuf buf) {
            Buffers.writeString(buf, group);
            Buffers.writeString(buf, memberId);
            buf.writeInt(generation);
        }

        public static HeartbeatRequest readFrom(ByteBuf buf) {
            return new HeartbeatRequest(Buffers.readString(buf), Buffers.readString(buf), buf.readInt());
        }
    }

    public record HeartbeatResponse(ErrorCode error) implements ApiMessage {
        @Override
        public void writeTo(ByteBuf buf) {
            buf.writeShort(error.id);
        }

        public static HeartbeatResponse readFrom(ByteBuf buf) {
            return new HeartbeatResponse(ErrorCode.fromId(buf.readShort()));
        }
    }

    public record LeaveRequest(String group, String memberId) implements ApiMessage {
        @Override
        public void writeTo(ByteBuf buf) {
            Buffers.writeString(buf, group);
            Buffers.writeString(buf, memberId);
        }

        public static LeaveRequest readFrom(ByteBuf buf) {
            return new LeaveRequest(Buffers.readString(buf), Buffers.readString(buf));
        }
    }

    public record LeaveResponse(ErrorCode error) implements ApiMessage {
        @Override
        public void writeTo(ByteBuf buf) {
            buf.writeShort(error.id);
        }

        public static LeaveResponse readFrom(ByteBuf buf) {
            return new LeaveResponse(ErrorCode.fromId(buf.readShort()));
        }
    }

    public record OffsetEntry(TopicPartition tp, long offset) {}

    public record OffsetCommitRequest(String group, int generation, String memberId,
                                      List<OffsetEntry> offsets) implements ApiMessage {
        @Override
        public void writeTo(ByteBuf buf) {
            Buffers.writeString(buf, group);
            buf.writeInt(generation);
            Buffers.writeString(buf, memberId);
            Buffers.writeList(buf, offsets, (b, e) -> {
                e.tp().writeTo(b);
                b.writeLong(e.offset());
            });
        }

        public static OffsetCommitRequest readFrom(ByteBuf buf) {
            return new OffsetCommitRequest(Buffers.readString(buf), buf.readInt(), Buffers.readString(buf),
                    Buffers.readList(buf, b -> new OffsetEntry(TopicPartition.readFrom(b), b.readLong())));
        }
    }

    public record OffsetCommitResponse(ErrorCode error) implements ApiMessage {
        @Override
        public void writeTo(ByteBuf buf) {
            buf.writeShort(error.id);
        }

        public static OffsetCommitResponse readFrom(ByteBuf buf) {
            return new OffsetCommitResponse(ErrorCode.fromId(buf.readShort()));
        }
    }

    public record OffsetFetchRequest(String group, List<String> topics) implements ApiMessage {
        @Override
        public void writeTo(ByteBuf buf) {
            Buffers.writeString(buf, group);
            Buffers.writeList(buf, topics, Buffers::writeString);
        }

        public static OffsetFetchRequest readFrom(ByteBuf buf) {
            return new OffsetFetchRequest(Buffers.readString(buf), Buffers.readList(buf, Buffers::readString));
        }
    }

    public record OffsetFetchResponse(ErrorCode error, List<OffsetEntry> offsets) implements ApiMessage {
        @Override
        public void writeTo(ByteBuf buf) {
            buf.writeShort(error.id);
            Buffers.writeList(buf, offsets, (b, e) -> {
                e.tp().writeTo(b);
                b.writeLong(e.offset());
            });
        }

        public static OffsetFetchResponse readFrom(ByteBuf buf) {
            return new OffsetFetchResponse(ErrorCode.fromId(buf.readShort()),
                    Buffers.readList(buf, b -> new OffsetEntry(TopicPartition.readFrom(b), b.readLong())));
        }
    }
}
