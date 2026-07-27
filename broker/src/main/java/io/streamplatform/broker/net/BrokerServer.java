package io.streamplatform.broker.net;

import io.streamplatform.broker.BrokerMetrics;
import io.streamplatform.protocol.ApiKey;
import io.streamplatform.protocol.msg.ApiMessage;
import io.streamplatform.protocol.msg.MessageCodec;
import io.streamplatform.transport.Frames;
import io.netty.bootstrap.ServerBootstrap;
import io.netty.buffer.ByteBuf;
import io.netty.channel.Channel;
import io.netty.channel.ChannelHandlerContext;
import io.netty.channel.ChannelInitializer;
import io.netty.channel.ChannelOption;
import io.netty.channel.EventLoopGroup;
import io.netty.channel.WriteBufferWaterMark;
import io.netty.channel.nio.NioEventLoopGroup;
import io.netty.channel.socket.SocketChannel;
import io.netty.channel.socket.nio.NioServerSocketChannel;
import io.netty.handler.codec.DecoderException;
import io.netty.util.concurrent.DefaultThreadFactory;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;

/**
 * The broker's Netty front end. Frames are decoded on the event loop, then each
 * request is handled on a striped executor picked by connection, which keeps
 * per-connection ordering (a producer's batches append in send order) while
 * different connections proceed in parallel. Responses may complete
 * asynchronously (quorum produces, long-poll fetches) and are written back on
 * the channel whenever they finish.
 *
 * <p>Backpressure: when a connection's write buffer passes its high watermark
 * (a slow consumer) or too many requests are queued, the channel's autoRead is
 * switched off so TCP flow control pushes back on the client instead of the
 * broker buffering without bound.
 */
public final class BrokerServer implements AutoCloseable {

    private static final Logger log = LoggerFactory.getLogger(BrokerServer.class);

    /** Handles one decoded request and eventually yields a response body. */
    public interface Router {
        CompletableFuture<ApiMessage> route(ApiKey apiKey, ApiMessage request, int senderHint);

        /** Returns true if the request should be silently dropped (fault injection). */
        boolean shouldDrop(ApiKey apiKey, ApiMessage request);
    }

    private final int port;
    private final Router router;
    private final BrokerMetrics metrics;
    private final EventLoopGroup bossGroup;
    private final EventLoopGroup workerGroup;
    private final ExecutorService[] handlerPool;
    private Channel serverChannel;

    public BrokerServer(int brokerId, int port, Router router, BrokerMetrics metrics) {
        this.port = port;
        this.router = router;
        this.metrics = metrics;
        this.bossGroup = new NioEventLoopGroup(1, new DefaultThreadFactory("broker-" + brokerId + "-boss", true));
        this.workerGroup = new NioEventLoopGroup(0, new DefaultThreadFactory("broker-" + brokerId + "-io", true));
        int stripes = Math.max(2, Runtime.getRuntime().availableProcessors() / 2);
        this.handlerPool = new ExecutorService[stripes];
        for (int i = 0; i < stripes; i++) {
            String name = "broker-" + brokerId + "-handler-" + i;
            handlerPool[i] = Executors.newSingleThreadExecutor(r -> {
                Thread t = new Thread(r, name);
                t.setDaemon(true);
                return t;
            });
        }
    }

    public void start() throws InterruptedException {
        ServerBootstrap bootstrap = new ServerBootstrap()
                .group(bossGroup, workerGroup)
                .channel(NioServerSocketChannel.class)
                .option(ChannelOption.SO_BACKLOG, 256)
                .childOption(ChannelOption.TCP_NODELAY, true)
                .childOption(ChannelOption.WRITE_BUFFER_WATER_MARK,
                        new WriteBufferWaterMark(512 * 1024, 2 * 1024 * 1024))
                .childHandler(new ChannelInitializer<SocketChannel>() {
                    @Override
                    protected void initChannel(SocketChannel ch) {
                        Frames.addLengthCodec(ch.pipeline());
                        ch.pipeline().addLast(new RequestHandler());
                    }
                });
        serverChannel = bootstrap.bind(port).sync().channel();
        log.info("Listening on port {}", port);
    }

    private final class RequestHandler extends io.netty.channel.SimpleChannelInboundHandler<ByteBuf> {

        @Override
        public void channelActive(ChannelHandlerContext ctx) {
            metrics.activeConnections.inc();
        }

        @Override
        public void channelInactive(ChannelHandlerContext ctx) {
            metrics.activeConnections.dec();
        }

        @Override
        public void channelWritabilityChanged(ChannelHandlerContext ctx) {
            // Slow reader on the other side: stop reading until the buffer drains.
            ctx.channel().config().setAutoRead(ctx.channel().isWritable());
        }

        @Override
        protected void channelRead0(ChannelHandlerContext ctx, ByteBuf frame) {
            ApiKey apiKey = ApiKey.fromId(frame.readShort());
            int correlationId = frame.readInt();
            ApiMessage request = MessageCodec.readRequest(apiKey, frame);
            if (router.shouldDrop(apiKey, request)) {
                return; // Injected partition: behave as if the request never arrived.
            }
            long startNanos = System.nanoTime();
            ExecutorService executor = handlerPool[stripe(ctx.channel())];
            executor.execute(() -> {
                try {
                    router.route(apiKey, request, -1).whenComplete((response, error) -> {
                        metrics.requests.labels(apiKey.name()).inc();
                        metrics.requestLatency.labels(apiKey.name())
                                .observe((System.nanoTime() - startNanos) / 1e9);
                        if (error != null || response == null) {
                            log.warn("Request {} failed", apiKey, error);
                            ctx.close();
                            return;
                        }
                        ByteBuf out = ctx.alloc().buffer(64);
                        out.writeShort(apiKey.id);
                        out.writeInt(correlationId);
                        response.writeTo(out);
                        ctx.writeAndFlush(out, ctx.voidPromise());
                    });
                } catch (Exception e) {
                    log.warn("Request {} failed synchronously", apiKey, e);
                    ctx.close();
                }
            });
        }

        @Override
        public void exceptionCaught(ChannelHandlerContext ctx, Throwable cause) {
            if (!(cause instanceof DecoderException)) {
                log.debug("Connection error: {}", cause.toString());
            }
            ctx.close();
        }
    }

    private int stripe(Channel channel) {
        return (channel.id().hashCode() & 0x7fffffff) % handlerPool.length;
    }

    @Override
    public void close() {
        if (serverChannel != null) {
            serverChannel.close();
        }
        bossGroup.shutdownGracefully(0, 200, java.util.concurrent.TimeUnit.MILLISECONDS);
        workerGroup.shutdownGracefully(0, 200, java.util.concurrent.TimeUnit.MILLISECONDS);
        for (ExecutorService executor : handlerPool) {
            executor.shutdownNow();
        }
    }
}
