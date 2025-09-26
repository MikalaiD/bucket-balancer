package io.github.mikalaid.netty;

import io.github.mikalaid.balancer.Balancer;
import io.netty.bootstrap.ServerBootstrap;
import io.netty.channel.Channel;
import io.netty.channel.ChannelFuture;
import io.netty.channel.ChannelHandler;
import io.netty.channel.ChannelInitializer;
import io.netty.channel.ChannelOption;
import io.netty.channel.EventLoopGroup;
import io.netty.channel.MultiThreadIoEventLoopGroup;
import io.netty.channel.nio.NioIoHandler;
import io.netty.channel.socket.SocketChannel;
import io.netty.channel.socket.nio.NioServerSocketChannel;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.SmartLifecycle;
import org.springframework.stereotype.Component;


@Component
@Slf4j
@ChannelHandler.Sharable
public class NettyServer implements SmartLifecycle {
    private final ObjectProvider<Decoder> decoderProvider;
    private final ObjectProvider<Encoder> encoderProvider;
    private final ObjectProvider<Balancer> balancerProvider;
    private final ServerBootstrap serverBootstrap;
    private final EventLoopGroup bossGroup;
    private final EventLoopGroup workerGroup;
    private Channel serverChannel;
    private volatile boolean running = false;

    private final int port;

    public NettyServer(ObjectProvider<Decoder> decoderProvider,
                       ObjectProvider<Encoder> encoderProvider,
                       ObjectProvider<Balancer> balancerProvider,
                       @Value("${netty.server.port:8089}") int port) {
        this.bossGroup = new MultiThreadIoEventLoopGroup(NioIoHandler.newFactory());
        this.workerGroup = new MultiThreadIoEventLoopGroup(NioIoHandler.newFactory());
        this.serverBootstrap = new ServerBootstrap();
        this.decoderProvider = decoderProvider;
        this.encoderProvider = encoderProvider;
        this.balancerProvider = balancerProvider;
        this.port = port;
    }

    @Override
    public void start() {
        try {
            serverBootstrap.group(bossGroup, workerGroup)
                    .channel(NioServerSocketChannel.class)
                    .childHandler(new SocketChannelChannelInitializer())
                    .option(ChannelOption.SO_REUSEADDR, true)
                    .option(ChannelOption.TCP_NODELAY, true)
                    .option(ChannelOption.SO_KEEPALIVE, true)
                    .childOption(ChannelOption.TCP_NODELAY, true)
                    .childOption(ChannelOption.SO_KEEPALIVE, true);

            ChannelFuture future = serverBootstrap.bind(port).sync();
            serverChannel = future.channel();
            running = true;

            log.info("Netty server started on port {}", port);

            // Don't block here - let Spring continue
            serverChannel.closeFuture().addListener(closeFuture -> {
                log.info("Netty server stopped");
            });

        } catch (InterruptedException e) {
            log.error("Failed to start Netty server", e);
            Thread.currentThread().interrupt();
        }
    }

    @Override
    public void stop() {
        if (serverChannel != null) {
            serverChannel.close().awaitUninterruptibly();
        }
        bossGroup.shutdownGracefully();
        workerGroup.shutdownGracefully();
        running = false;
        log.info("Netty server shutdown complete");
    }

    @Override
    public boolean isRunning() {
        return running;
    }

    @Override
    public int getPhase() {
        return Integer.MAX_VALUE;
    }

    private class SocketChannelChannelInitializer extends ChannelInitializer<SocketChannel> {
        @Override
        public void initChannel(SocketChannel ch) {
            ch.pipeline().addLast(decoderProvider.getObject()).addLast(encoderProvider.getObject()).addLast(balancerProvider.getObject());
        }
    }
}