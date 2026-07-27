package io.streamplatform.protocol.msg;

import io.netty.buffer.ByteBuf;

/** Marker for protocol request/response bodies. */
public interface ApiMessage {
    void writeTo(ByteBuf buf);
}
