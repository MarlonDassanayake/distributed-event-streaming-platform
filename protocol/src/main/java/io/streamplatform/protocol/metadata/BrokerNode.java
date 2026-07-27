package io.streamplatform.protocol.metadata;

import io.streamplatform.protocol.Buffers;
import io.netty.buffer.ByteBuf;

/** Identity and address of one broker in the cluster. */
public record BrokerNode(int id, String host, int port) {

    public void writeTo(ByteBuf buf) {
        buf.writeInt(id);
        Buffers.writeString(buf, host);
        buf.writeInt(port);
    }

    public static BrokerNode readFrom(ByteBuf buf) {
        return new BrokerNode(buf.readInt(), Buffers.readString(buf), buf.readInt());
    }

    @Override
    public String toString() {
        return id + "@" + host + ":" + port;
    }
}
