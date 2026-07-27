package io.streamplatform.protocol;

import io.streamplatform.protocol.metadata.BrokerNode;
import io.streamplatform.protocol.metadata.ClusterMetadata;
import io.streamplatform.protocol.metadata.PartitionMeta;
import io.streamplatform.protocol.msg.ApiMessage;
import io.streamplatform.protocol.msg.Fetch;
import io.streamplatform.protocol.msg.Group;
import io.streamplatform.protocol.msg.Internal;
import io.streamplatform.protocol.msg.MessageCodec;
import io.streamplatform.protocol.msg.Produce;
import io.netty.buffer.ByteBuf;
import io.netty.buffer.Unpooled;
import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;

class MessageSerdeTest {

    private static ApiMessage roundTripRequest(ApiKey key, ApiMessage message) {
        ByteBuf buf = Unpooled.buffer();
        message.writeTo(buf);
        ApiMessage parsed = MessageCodec.readRequest(key, buf);
        assertThat(buf.readableBytes()).isZero();
        return parsed;
    }

    private static ApiMessage roundTripResponse(ApiKey key, ApiMessage message) {
        ByteBuf buf = Unpooled.buffer();
        message.writeTo(buf);
        ApiMessage parsed = MessageCodec.readResponse(key, buf);
        assertThat(buf.readableBytes()).isZero();
        return parsed;
    }

    @Test
    void produceRoundTrip() {
        Produce.Request request = new Produce.Request("orders", Produce.ACKS_QUORUM, 5000,
                List.of(new Produce.PartitionBatch(2, new byte[] {1, 2, 3})));
        Produce.Request parsed = (Produce.Request) roundTripRequest(ApiKey.PRODUCE, request);
        assertThat(parsed.topic()).isEqualTo("orders");
        assertThat(parsed.acks()).isEqualTo(Produce.ACKS_QUORUM);
        assertThat(parsed.batches()).hasSize(1);
        assertThat(parsed.batches().getFirst().batch()).containsExactly(1, 2, 3);

        Produce.Response response = new Produce.Response(
                List.of(new Produce.PartitionResult(2, ErrorCode.NONE, 41)));
        Produce.Response parsedResponse = (Produce.Response) roundTripResponse(ApiKey.PRODUCE, response);
        assertThat(parsedResponse.results().getFirst().baseOffset()).isEqualTo(41);
    }

    @Test
    void fetchRoundTrip() {
        Fetch.Request request = new Fetch.Request(2, 500, 1, List.of(
                new Fetch.PartitionFetch(new TopicPartition("orders", 1), 77, 3, 1 << 20)));
        Fetch.Request parsed = (Fetch.Request) roundTripRequest(ApiKey.FETCH, request);
        assertThat(parsed.fromFollower()).isTrue();
        assertThat(parsed.partitions().getFirst().fetchOffset()).isEqualTo(77);

        Fetch.Response response = new Fetch.Response(List.of(new Fetch.PartitionData(
                new TopicPartition("orders", 1), ErrorCode.DIVERGING_EPOCH, 10, 0, 8, null)));
        Fetch.Response parsedResponse = (Fetch.Response) roundTripResponse(ApiKey.FETCH, response);
        assertThat(parsedResponse.partitions().getFirst().error()).isEqualTo(ErrorCode.DIVERGING_EPOCH);
        assertThat(parsedResponse.partitions().getFirst().divergentEndOffset()).isEqualTo(8);
        assertThat(parsedResponse.partitions().getFirst().batches()).isNull();
    }

    @Test
    void clusterMetadataRoundTrip() {
        ClusterMetadata metadata = new ClusterMetadata(9, 4, 1,
                List.of(new BrokerNode(1, "b1", 9092), new BrokerNode(2, "b2", 9092)),
                Map.of("orders", List.of(
                        new PartitionMeta(0, 1, 3, List.of(1, 2)),
                        new PartitionMeta(1, 2, 2, List.of(2, 1)))));
        ClusterMetadata parsed = ClusterMetadata.fromBytes(metadata.toBytes());
        assertThat(parsed).isEqualTo(metadata);
        assertThat(parsed.leaderOf(new TopicPartition("orders", 1)).orElseThrow().host()).isEqualTo("b2");
    }

    @Test
    void groupMessagesRoundTrip() {
        Group.JoinRequest join = new Group.JoinRequest("g", "", 6000, 15000, List.of("a", "b"));
        Group.JoinRequest parsedJoin = (Group.JoinRequest) roundTripRequest(ApiKey.JOIN_GROUP, join);
        assertThat(parsedJoin.topics()).containsExactly("a", "b");

        Group.JoinResponse joinResponse = new Group.JoinResponse(ErrorCode.NONE, 3, "m-1",
                List.of(new TopicPartition("a", 0)));
        Group.JoinResponse parsedJoinResponse =
                (Group.JoinResponse) roundTripResponse(ApiKey.JOIN_GROUP, joinResponse);
        assertThat(parsedJoinResponse.assignment()).containsExactly(new TopicPartition("a", 0));

        Group.OffsetCommitRequest commit = new Group.OffsetCommitRequest("g", 3, "m-1",
                List.of(new Group.OffsetEntry(new TopicPartition("a", 0), 42)));
        Group.OffsetCommitRequest parsedCommit =
                (Group.OffsetCommitRequest) roundTripRequest(ApiKey.OFFSET_COMMIT, commit);
        assertThat(parsedCommit.offsets().getFirst().offset()).isEqualTo(42);
    }

    @Test
    void internalMessagesRoundTrip() {
        Internal.VoteRequest vote = new Internal.VoteRequest(2, 9);
        assertThat(roundTripRequest(ApiKey.VOTE, vote)).isEqualTo(vote);

        Internal.ReplicaStateResponse states = new Internal.ReplicaStateResponse(List.of(
                new Internal.ReplicaLogState(new TopicPartition("t", 0), 5, 1000)));
        Internal.ReplicaStateResponse parsed =
                (Internal.ReplicaStateResponse) roundTripResponse(ApiKey.REPLICA_STATE, states);
        assertThat(parsed.states().getFirst().logEndOffset()).isEqualTo(1000);

        Internal.ClusterStateResponse empty = new Internal.ClusterStateResponse(false, null);
        Internal.ClusterStateResponse parsedEmpty =
                (Internal.ClusterStateResponse) roundTripResponse(ApiKey.CLUSTER_STATE, empty);
        assertThat(parsedEmpty.hasState()).isFalse();
    }
}
