package io.streamplatform.protocol.msg;

import io.streamplatform.protocol.Buffers;
import io.streamplatform.protocol.ErrorCode;
import io.streamplatform.protocol.TopicPartition;
import io.streamplatform.protocol.metadata.ClusterMetadata;
import io.netty.buffer.ByteBuf;

import java.util.List;

/**
 * Inter-broker control-plane RPCs: controller election votes, metadata push,
 * liveness pings and replica log-state queries used during leader election.
 */
public final class Internal {

    private Internal() {}

    /**
     * A candidate asks a peer to endorse it as controller for {@code proposedEpoch}.
     * The peer grants iff the proposed epoch is strictly greater than any epoch it
     * has already seen or granted (persisted before answering, Raft-style).
     */
    public record VoteRequest(int candidateId, int proposedEpoch) implements ApiMessage {
        @Override
        public void writeTo(ByteBuf buf) {
            buf.writeInt(candidateId);
            buf.writeInt(proposedEpoch);
        }

        public static VoteRequest readFrom(ByteBuf buf) {
            return new VoteRequest(buf.readInt(), buf.readInt());
        }
    }

    public record VoteResponse(boolean granted, int knownControllerEpoch) implements ApiMessage {
        @Override
        public void writeTo(ByteBuf buf) {
            buf.writeBoolean(granted);
            buf.writeInt(knownControllerEpoch);
        }

        public static VoteResponse readFrom(ByteBuf buf) {
            return new VoteResponse(buf.readBoolean(), buf.readInt());
        }
    }

    /** Controller pushes a full metadata snapshot; brokers fence stale controller epochs. */
    public record ApplyMetadataRequest(ClusterMetadata metadata) implements ApiMessage {
        @Override
        public void writeTo(ByteBuf buf) {
            metadata.writeTo(buf);
        }

        public static ApplyMetadataRequest readFrom(ByteBuf buf) {
            return new ApplyMetadataRequest(ClusterMetadata.readFrom(buf));
        }
    }

    public record ApplyMetadataResponse(ErrorCode error) implements ApiMessage {
        @Override
        public void writeTo(ByteBuf buf) {
            buf.writeShort(error.id);
        }

        public static ApplyMetadataResponse readFrom(ByteBuf buf) {
            return new ApplyMetadataResponse(ErrorCode.fromId(buf.readShort()));
        }
    }

    /** A newly elected controller collects the freshest persisted metadata snapshot. */
    public record ClusterStateRequest(int senderId) implements ApiMessage {
        @Override
        public void writeTo(ByteBuf buf) {
            buf.writeInt(senderId);
        }

        public static ClusterStateRequest readFrom(ByteBuf buf) {
            return new ClusterStateRequest(buf.readInt());
        }
    }

    public record ClusterStateResponse(boolean hasState, ClusterMetadata metadata) implements ApiMessage {
        @Override
        public void writeTo(ByteBuf buf) {
            buf.writeBoolean(hasState);
            if (hasState) metadata.writeTo(buf);
        }

        public static ClusterStateResponse readFrom(ByteBuf buf) {
            boolean hasState = buf.readBoolean();
            return new ClusterStateResponse(hasState, hasState ? ClusterMetadata.readFrom(buf) : null);
        }
    }

    /**
     * Controller asks a replica for its log state per partition; leader election
     * picks the live replica with the highest (lastEpoch, logEndOffset).
     */
    public record ReplicaStateRequest(int senderId, List<TopicPartition> partitions) implements ApiMessage {
        @Override
        public void writeTo(ByteBuf buf) {
            buf.writeInt(senderId);
            Buffers.writeList(buf, partitions, (b, tp) -> tp.writeTo(b));
        }

        public static ReplicaStateRequest readFrom(ByteBuf buf) {
            return new ReplicaStateRequest(buf.readInt(), Buffers.readList(buf, TopicPartition::readFrom));
        }
    }

    public record ReplicaLogState(TopicPartition tp, int lastEpoch, long logEndOffset) {}

    public record ReplicaStateResponse(List<ReplicaLogState> states) implements ApiMessage {
        @Override
        public void writeTo(ByteBuf buf) {
            Buffers.writeList(buf, states, (b, s) -> {
                s.tp().writeTo(b);
                b.writeInt(s.lastEpoch());
                b.writeLong(s.logEndOffset());
            });
        }

        public static ReplicaStateResponse readFrom(ByteBuf buf) {
            return new ReplicaStateResponse(Buffers.readList(buf,
                    b -> new ReplicaLogState(TopicPartition.readFrom(b), b.readInt(), b.readLong())));
        }
    }

    /** Periodic controller → broker liveness ping carrying the current epoch/version. */
    public record BrokerPingRequest(int controllerId, int controllerEpoch, long metadataVersion)
            implements ApiMessage {
        @Override
        public void writeTo(ByteBuf buf) {
            buf.writeInt(controllerId);
            buf.writeInt(controllerEpoch);
            buf.writeLong(metadataVersion);
        }

        public static BrokerPingRequest readFrom(ByteBuf buf) {
            return new BrokerPingRequest(buf.readInt(), buf.readInt(), buf.readLong());
        }
    }

    public record BrokerPingResponse(ErrorCode error, long metadataVersion) implements ApiMessage {
        @Override
        public void writeTo(ByteBuf buf) {
            buf.writeShort(error.id);
            buf.writeLong(metadataVersion);
        }

        public static BrokerPingResponse readFrom(ByteBuf buf) {
            return new BrokerPingResponse(ErrorCode.fromId(buf.readShort()), buf.readLong());
        }
    }
}
