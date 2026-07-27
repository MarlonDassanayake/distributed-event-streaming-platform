package io.streamplatform.transport;

import io.streamplatform.protocol.ApiKey;
import io.streamplatform.protocol.msg.ApiMessage;
import io.streamplatform.protocol.msg.MessageCodec;
import io.netty.bootstrap.Bootstrap;
import io.netty.buffer.ByteBuf;
import io.netty.channel.Channel;
import io.netty.channel.ChannelHandlerContext;
import io.netty.channel.ChannelInitializer;
import io.netty.channel.ChannelOption;
import io.netty.channel.EventLoopGroup;
import io.netty.channel.SimpleChannelInboundHandler;
import io.netty.channel.socket.SocketChannel;
import io.netty.channel.socket.nio.NioSocketChannel;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.net.InetSocketAddress;
import java.util.Iterator;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * An asynchronous request/response connection to one broker. Requests are
 * correlated by id; responses complete the matching future on the Netty event
 * loop. The connection is (re)established lazily and all in-flight requests fail
 * fast when it drops.
 */
public final class RequestClient implements AutoCloseable {

    private static final Logger log = LoggerFactory.getLogger(RequestClient.class);

    private final String selfTag;
    private final String peerTag;
    private final InetSocketAddress address;
    private final EventLoopGroup eventLoopGroup;
    private final AtomicInteger correlation = new AtomicInteger();
    private final Map<Integer, Pending> pending = new ConcurrentHashMap<>();
    private final Object connectLock = new Object();
    private volatile CompletableFuture<Channel> channelFuture;
    private volatile boolean closed;

    private record Pending(ApiKey apiKey, CompletableFuture<ApiMessage> future) {}

    public RequestClient(String selfTag, String peerTag, InetSocketAddress address, EventLoopGroup group) {
        this.selfTag = selfTag;
        this.peerTag = peerTag;
        this.address = address;
        this.eventLoopGroup = group;
    }

    public InetSocketAddress address() {
        return address;
    }

    /**
     * Sends a request; the returned future completes with the parsed response
     * body, or exceptionally on disconnect, timeout or injected partition.
     */
    public CompletableFuture<ApiMessage> send(ApiKey apiKey, ApiMessage request, long timeoutMs) {
        if (closed) return CompletableFuture.failedFuture(new IllegalStateException("client closed"));
        if (FaultInjector.isBlocked(selfTag, peerTag)) {
            // Simulate a partition: the request never arrives; the caller times out.
            CompletableFuture<ApiMessage> dropped = new CompletableFuture<>();
            eventLoopGroup.next().schedule(
                    () -> dropped.completeExceptionally(new RequestTimeoutException(apiKey + " to " + peerTag + " timed out (partitioned)")),
                    timeoutMs, TimeUnit.MILLISECONDS);
            return dropped;
        }
        CompletableFuture<ApiMessage> future = new CompletableFuture<>();
        connected().whenComplete((channel, err) -> {
            if (err != null) {
                future.completeExceptionally(err);
                return;
            }
            int id = correlation.incrementAndGet();
            pending.put(id, new Pending(apiKey, future));
            ByteBuf buf = channel.alloc().buffer(64);
            buf.writeShort(apiKey.id);
            buf.writeInt(id);
            request.writeTo(buf);
            channel.writeAndFlush(buf).addListener(f -> {
                if (!f.isSuccess() && pending.remove(id) != null) {
                    future.completeExceptionally(f.cause());
                }
            });
            channel.eventLoop().schedule(() -> {
                if (pending.remove(id) != null) {
                    future.completeExceptionally(
                            new RequestTimeoutException(apiKey + " to " + address + " timed out after " + timeoutMs + "ms"));
                }
            }, timeoutMs, TimeUnit.MILLISECONDS);
        });
        return future;
    }

    private CompletableFuture<Channel> connected() {
        CompletableFuture<Channel> current = channelFuture;
        if (current != null && !current.isCompletedExceptionally()) {
            Channel ch = current.getNow(null);
            if (ch == null || ch.isActive()) return current;
        }
        synchronized (connectLock) {
            current = channelFuture;
            if (current != null && !current.isCompletedExceptionally()) {
                Channel ch = current.getNow(null);
                if (ch == null || ch.isActive()) return current;
            }
            CompletableFuture<Channel> fresh = new CompletableFuture<>();
            channelFuture = fresh;
            Bootstrap bootstrap = new Bootstrap()
                    .group(eventLoopGroup)
                    .channel(NioSocketChannel.class)
                    .option(ChannelOption.TCP_NODELAY, true)
                    .option(ChannelOption.CONNECT_TIMEOUT_MILLIS, 5000)
                    .handler(new ChannelInitializer<SocketChannel>() {
                        @Override
                        protected void initChannel(SocketChannel ch) {
                            Frames.addLengthCodec(ch.pipeline());
                            ch.pipeline().addLast(new ResponseHandler());
                        }
                    });
            bootstrap.connect(address).addListener(f -> {
                if (f.isSuccess()) {
                    fresh.complete(((io.netty.channel.ChannelFuture) f).channel());
                } else {
                    fresh.completeExceptionally(new DisconnectedException("connect to " + address + " failed", f.cause()));
                }
            });
            return fresh;
        }
    }

    private final class ResponseHandler extends SimpleChannelInboundHandler<ByteBuf> {
        @Override
        protected void channelRead0(ChannelHandlerContext ctx, ByteBuf buf) {
            short apiId = buf.readShort();
            int id = buf.readInt();
            Pending p = pending.remove(id);
            if (p == null) return; // Timed out already.
            try {
                p.future().complete(MessageCodec.readResponse(ApiKey.fromId(apiId), buf));
            } catch (Exception e) {
                p.future().completeExceptionally(e);
            }
        }

        @Override
        public void channelInactive(ChannelHandlerContext ctx) {
            failAllPending(new DisconnectedException("connection to " + address + " closed", null));
        }

        @Override
        public void exceptionCaught(ChannelHandlerContext ctx, Throwable cause) {
            log.debug("Connection error to {}: {}", address, cause.toString());
            ctx.close();
        }
    }

    private void failAllPending(Throwable cause) {
        Iterator<Map.Entry<Integer, Pending>> it = pending.entrySet().iterator();
        while (it.hasNext()) {
            Pending p = it.next().getValue();
            it.remove();
            p.future().completeExceptionally(cause);
        }
    }

    @Override
    public void close() {
        closed = true;
        CompletableFuture<Channel> current = channelFuture;
        if (current != null) {
            current.thenAccept(Channel::close);
        }
        failAllPending(new DisconnectedException("client closed", null));
    }
}
