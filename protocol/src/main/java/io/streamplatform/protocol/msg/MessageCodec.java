package io.streamplatform.protocol.msg;

import io.streamplatform.protocol.ApiKey;
import io.netty.buffer.ByteBuf;

/** Maps an {@link ApiKey} to the parser for its request/response body. */
public final class MessageCodec {

    private MessageCodec() {}

    public static ApiMessage readRequest(ApiKey key, ByteBuf buf) {
        return switch (key) {
            case PRODUCE -> Produce.Request.readFrom(buf);
            case FETCH -> Fetch.Request.readFrom(buf);
            case METADATA -> Admin.MetadataRequest.readFrom(buf);
            case CREATE_TOPIC -> Admin.CreateTopicRequest.readFrom(buf);
            case LIST_OFFSETS -> Admin.ListOffsetsRequest.readFrom(buf);
            case JOIN_GROUP -> Group.JoinRequest.readFrom(buf);
            case HEARTBEAT -> Group.HeartbeatRequest.readFrom(buf);
            case LEAVE_GROUP -> Group.LeaveRequest.readFrom(buf);
            case OFFSET_COMMIT -> Group.OffsetCommitRequest.readFrom(buf);
            case OFFSET_FETCH -> Group.OffsetFetchRequest.readFrom(buf);
            case VOTE -> Internal.VoteRequest.readFrom(buf);
            case APPLY_METADATA -> Internal.ApplyMetadataRequest.readFrom(buf);
            case CLUSTER_STATE -> Internal.ClusterStateRequest.readFrom(buf);
            case REPLICA_STATE -> Internal.ReplicaStateRequest.readFrom(buf);
            case BROKER_PING -> Internal.BrokerPingRequest.readFrom(buf);
        };
    }

    public static ApiMessage readResponse(ApiKey key, ByteBuf buf) {
        return switch (key) {
            case PRODUCE -> Produce.Response.readFrom(buf);
            case FETCH -> Fetch.Response.readFrom(buf);
            case METADATA -> Admin.MetadataResponse.readFrom(buf);
            case CREATE_TOPIC -> Admin.CreateTopicResponse.readFrom(buf);
            case LIST_OFFSETS -> Admin.ListOffsetsResponse.readFrom(buf);
            case JOIN_GROUP -> Group.JoinResponse.readFrom(buf);
            case HEARTBEAT -> Group.HeartbeatResponse.readFrom(buf);
            case LEAVE_GROUP -> Group.LeaveResponse.readFrom(buf);
            case OFFSET_COMMIT -> Group.OffsetCommitResponse.readFrom(buf);
            case OFFSET_FETCH -> Group.OffsetFetchResponse.readFrom(buf);
            case VOTE -> Internal.VoteResponse.readFrom(buf);
            case APPLY_METADATA -> Internal.ApplyMetadataResponse.readFrom(buf);
            case CLUSTER_STATE -> Internal.ClusterStateResponse.readFrom(buf);
            case REPLICA_STATE -> Internal.ReplicaStateResponse.readFrom(buf);
            case BROKER_PING -> Internal.BrokerPingResponse.readFrom(buf);
        };
    }
}
