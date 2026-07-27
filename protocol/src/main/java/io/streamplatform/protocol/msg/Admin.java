package io.streamplatform.protocol.msg;

import io.streamplatform.protocol.Buffers;
import io.streamplatform.protocol.ErrorCode;
import io.streamplatform.protocol.TopicPartition;
import io.streamplatform.protocol.metadata.ClusterMetadata;
import io.netty.buffer.ByteBuf;

/** Metadata, topic-creation and offset-listing RPCs. */
public final class Admin {

    public static final long LIST_EARLIEST = -2L;
    public static final long LIST_LATEST = -1L;

    private Admin() {}

    public record MetadataRequest() implements ApiMessage {
        @Override
        public void writeTo(ByteBuf buf) {}

        public static MetadataRequest readFrom(ByteBuf buf) {
            return new MetadataRequest();
        }
    }

    public record MetadataResponse(ClusterMetadata metadata) implements ApiMessage {
        @Override
        public void writeTo(ByteBuf buf) {
            metadata.writeTo(buf);
        }

        public static MetadataResponse readFrom(ByteBuf buf) {
            return new MetadataResponse(ClusterMetadata.readFrom(buf));
        }
    }

    public record CreateTopicRequest(String name, int partitions, int replicationFactor)
            implements ApiMessage {
        @Override
        public void writeTo(ByteBuf buf) {
            Buffers.writeString(buf, name);
            buf.writeInt(partitions);
            buf.writeInt(replicationFactor);
        }

        public static CreateTopicRequest readFrom(ByteBuf buf) {
            return new CreateTopicRequest(Buffers.readString(buf), buf.readInt(), buf.readInt());
        }
    }

    public record CreateTopicResponse(ErrorCode error) implements ApiMessage {
        @Override
        public void writeTo(ByteBuf buf) {
            buf.writeShort(error.id);
        }

        public static CreateTopicResponse readFrom(ByteBuf buf) {
            return new CreateTopicResponse(ErrorCode.fromId(buf.readShort()));
        }
    }

    public record ListOffsetsRequest(TopicPartition tp, long type) implements ApiMessage {
        @Override
        public void writeTo(ByteBuf buf) {
            tp.writeTo(buf);
            buf.writeLong(type);
        }

        public static ListOffsetsRequest readFrom(ByteBuf buf) {
            return new ListOffsetsRequest(TopicPartition.readFrom(buf), buf.readLong());
        }
    }

    public record ListOffsetsResponse(ErrorCode error, long offset) implements ApiMessage {
        @Override
        public void writeTo(ByteBuf buf) {
            buf.writeShort(error.id);
            buf.writeLong(offset);
        }

        public static ListOffsetsResponse readFrom(ByteBuf buf) {
            return new ListOffsetsResponse(ErrorCode.fromId(buf.readShort()), buf.readLong());
        }
    }
}
