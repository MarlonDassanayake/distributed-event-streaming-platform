package io.streamplatform.protocol;

import io.netty.buffer.ByteBuf;

import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;
import java.util.function.BiConsumer;
import java.util.function.Function;

/** Helpers for reading/writing protocol primitives on a {@link ByteBuf}. */
public final class Buffers {

    private Buffers() {}

    public static void writeString(ByteBuf buf, String s) {
        if (s == null) {
            buf.writeShort(-1);
            return;
        }
        byte[] bytes = s.getBytes(StandardCharsets.UTF_8);
        buf.writeShort(bytes.length);
        buf.writeBytes(bytes);
    }

    public static String readString(ByteBuf buf) {
        int len = buf.readShort();
        if (len < 0) return null;
        byte[] bytes = new byte[len];
        buf.readBytes(bytes);
        return new String(bytes, StandardCharsets.UTF_8);
    }

    public static void writeBytes(ByteBuf buf, byte[] bytes) {
        if (bytes == null) {
            buf.writeInt(-1);
            return;
        }
        buf.writeInt(bytes.length);
        buf.writeBytes(bytes);
    }

    public static byte[] readBytes(ByteBuf buf) {
        int len = buf.readInt();
        if (len < 0) return null;
        byte[] bytes = new byte[len];
        buf.readBytes(bytes);
        return bytes;
    }

    public static <T> void writeList(ByteBuf buf, List<T> items, BiConsumer<ByteBuf, T> writer) {
        buf.writeInt(items.size());
        for (T item : items) writer.accept(buf, item);
    }

    public static <T> List<T> readList(ByteBuf buf, Function<ByteBuf, T> reader) {
        int n = buf.readInt();
        List<T> items = new ArrayList<>(n);
        for (int i = 0; i < n; i++) items.add(reader.apply(buf));
        return items;
    }
}
