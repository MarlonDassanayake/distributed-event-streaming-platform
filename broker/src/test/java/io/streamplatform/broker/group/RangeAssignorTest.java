package io.streamplatform.broker.group;

import io.streamplatform.protocol.TopicPartition;
import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;

class RangeAssignorTest {

    @Test
    void spreadsPartitionsEvenly() {
        Map<String, List<TopicPartition>> assignment = RangeAssignor.assign(
                Map.of("m1", List.of("t"), "m2", List.of("t")),
                Map.of("t", 6));
        assertThat(assignment.get("m1")).containsExactly(
                new TopicPartition("t", 0), new TopicPartition("t", 1), new TopicPartition("t", 2));
        assertThat(assignment.get("m2")).containsExactly(
                new TopicPartition("t", 3), new TopicPartition("t", 4), new TopicPartition("t", 5));
    }

    @Test
    void unevenCountsGiveEarlierMembersOneExtra() {
        Map<String, List<TopicPartition>> assignment = RangeAssignor.assign(
                Map.of("a", List.of("t"), "b", List.of("t"), "c", List.of("t")),
                Map.of("t", 7));
        assertThat(assignment.get("a")).hasSize(3);
        assertThat(assignment.get("b")).hasSize(2);
        assertThat(assignment.get("c")).hasSize(2);
        assertThat(assignment.values().stream().mapToInt(List::size).sum()).isEqualTo(7);
    }

    @Test
    void singleMemberTakesEverything() {
        Map<String, List<TopicPartition>> assignment = RangeAssignor.assign(
                Map.of("solo", List.of("t1", "t2")),
                Map.of("t1", 2, "t2", 3));
        assertThat(assignment.get("solo")).hasSize(5);
    }

    @Test
    void membersOnlyReceiveTopicsTheySubscribedTo() {
        Map<String, List<TopicPartition>> assignment = RangeAssignor.assign(
                Map.of("m1", List.of("a"), "m2", List.of("b")),
                Map.of("a", 2, "b", 2));
        assertThat(assignment.get("m1")).allMatch(tp -> tp.topic().equals("a"));
        assertThat(assignment.get("m2")).allMatch(tp -> tp.topic().equals("b"));
    }

    @Test
    void moreMembersThanPartitionsLeavesSomeIdle() {
        Map<String, List<TopicPartition>> assignment = RangeAssignor.assign(
                Map.of("a", List.of("t"), "b", List.of("t"), "c", List.of("t")),
                Map.of("t", 2));
        int assigned = assignment.values().stream().mapToInt(List::size).sum();
        assertThat(assigned).isEqualTo(2);
    }

    @Test
    void deterministicForSameMembership() {
        Map<String, List<String>> subs = Map.of("x", List.of("t"), "y", List.of("t"));
        Map<String, Integer> counts = Map.of("t", 5);
        assertThat(RangeAssignor.assign(subs, counts)).isEqualTo(RangeAssignor.assign(subs, counts));
    }
}
