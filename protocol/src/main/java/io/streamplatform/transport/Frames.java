package io.streamplatform.transport;

import io.netty.channel.ChannelPipeline;
import io.netty.handler.codec.LengthFieldBasedFrameDecoder;
import io.netty.handler.codec.LengthFieldPrepender;

/**
 * Wire framing shared by every connection:
 * {@code [int32 frameLength][int16 apiKey][int32 correlationId][body]}
 * in both directions (the response echoes the request's correlationId).
 */
public final class Frames {

    public static final int MAX_FRAME_BYTES = 128 * 1024 * 1024;

    private Frames() {}

    public static void addLengthCodec(ChannelPipeline pipeline) {
        pipeline.addLast("frameDecoder",
                new LengthFieldBasedFrameDecoder(MAX_FRAME_BYTES, 0, Integer.BYTES, 0, Integer.BYTES));
        pipeline.addLast("frameEncoder", new LengthFieldPrepender(Integer.BYTES));
    }
}
