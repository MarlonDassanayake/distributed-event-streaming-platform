package io.streamplatform.protocol;

import io.netty.buffer.ByteBuf;

/** A (topic, partition) pair. */
public record TopicPartition(String topic, int partition) implements Comparable<TopicPartition> {

    public void writeTo(ByteBuf buf) {
        Buffers.writeString(buf, topic);
        buf.writeInt(partition);
    }

    public static TopicPartition readFrom(ByteBuf buf) {
        return new TopicPartition(Buffers.readString(buf), buf.readInt());
    }

    @Override
    public int compareTo(TopicPartition o) {
        int c = topic.compareTo(o.topic);
        return c != 0 ? c : Integer.compare(partition, o.partition);
    }

    @Override
    public String toString() {
        return topic + "-" + partition;
    }
}
