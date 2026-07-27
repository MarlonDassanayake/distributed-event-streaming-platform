package io.streamplatform.broker.group;

import io.streamplatform.protocol.TopicPartition;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.TreeSet;

/**
 * Range assignment: per topic, subscribed members (sorted by member id) receive
 * contiguous chunks of partitions, sized as evenly as possible. Deterministic
 * for a given membership, so every rebalance with the same members yields the
 * same assignment.
 */
public final class RangeAssignor {

    private RangeAssignor() {}

    /**
     * @param subscriptions   member id → topics it subscribes to
     * @param partitionCounts topic → number of partitions
     */
    public static Map<String, List<TopicPartition>> assign(
            Map<String, List<String>> subscriptions,
            Map<String, Integer> partitionCounts) {
        Map<String, List<TopicPartition>> out = new HashMap<>();
        TreeSet<String> topics = new TreeSet<>();
        subscriptions.values().forEach(topics::addAll);
        for (String topic : topics) {
            Integer partitionCount = partitionCounts.get(topic);
            if (partitionCount == null || partitionCount <= 0) continue;
            List<String> subscribers = subscriptions.entrySet().stream()
                    .filter(e -> e.getValue().contains(topic))
                    .map(Map.Entry::getKey)
                    .sorted()
                    .toList();
            if (subscribers.isEmpty()) continue;
            int perMember = partitionCount / subscribers.size();
            int extra = partitionCount % subscribers.size();
            int cursor = 0;
            for (int i = 0; i < subscribers.size(); i++) {
                int count = perMember + (i < extra ? 1 : 0);
                for (int p = 0; p < count; p++) {
                    out.computeIfAbsent(subscribers.get(i), k -> new ArrayList<>())
                            .add(new TopicPartition(topic, cursor++));
                }
            }
        }
        return out;
    }
}
