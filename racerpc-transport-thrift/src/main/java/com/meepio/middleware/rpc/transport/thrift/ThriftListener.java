package com.meepio.middleware.rpc.transport.thrift;

import com.meepio.middleware.rpc.protocol.Frame;
import com.meepio.middleware.rpc.protocol.ProtocolConstants;
import com.meepio.middleware.rpc.transport.ProviderProtocol;
import io.netty.bootstrap.ServerBootstrap;
import io.netty.channel.Channel;
import io.netty.channel.ChannelHandlerContext;
import io.netty.channel.ChannelInitializer;
import io.netty.channel.EventLoopGroup;
import io.netty.channel.SimpleChannelInboundHandler;
import io.netty.channel.nio.NioEventLoopGroup;
import io.netty.channel.socket.SocketChannel;
import io.netty.channel.socket.nio.NioServerSocketChannel;
import io.netty.buffer.ByteBuf;
import io.netty.handler.codec.LengthFieldBasedFrameDecoder;
import java.net.InetSocketAddress;
import java.util.concurrent.TimeUnit;
import java.util.function.Consumer;

final class ThriftListener implements ProviderProtocol.Listener {
    private final ThriftDispatch dispatch = new ThriftDispatch();
    private EventLoopGroup group;
    private Channel listener;

    @Override
    public boolean export(String key, Class<?> api, Object implementation) {
        return dispatch.export(key, api);
    }

    private java.util.function.BiConsumer<String, Integer> connections = (protocol, delta) -> { };

    @Override
    public void onConnectionChange(java.util.function.BiConsumer<String, Integer> observer) {
        this.connections = observer;
    }

    @Override
    public void bind(int port, Consumer<Frame> processor) {
        group = new NioEventLoopGroup();
        try {
            listener = new ServerBootstrap().group(group).channel(NioServerSocketChannel.class)
                    .childHandler(new ChannelInitializer<SocketChannel>() {
                        @Override protected void initChannel(SocketChannel channel) {
                            connections.accept("thrift", 1);
                            channel.closeFuture().addListener(done -> connections.accept("thrift", -1));
                            channel.pipeline().addLast(new LengthFieldBasedFrameDecoder(
                                    ProtocolConstants.MAX_BODY_LENGTH + 4, 0, 4, 0, 4));
                            channel.pipeline().addLast(new SimpleChannelInboundHandler<ByteBuf>() {
                                @Override protected void channelRead0(ChannelHandlerContext ctx, ByteBuf in) throws Exception {
                                    byte[] payload = new byte[in.readableBytes()];
                                    in.readBytes(payload);
                                    dispatch.receive(ctx, payload, processor);
                                }

                                @Override public void exceptionCaught(ChannelHandlerContext ctx, Throwable cause) {
                                    ctx.close();
                                }
                            });
                        }
                    }).bind(port).syncUninterruptibly().channel();
        } catch (Throwable failure) {
            shutdownGracefully();
            throw new IllegalStateException("Cannot start Thrift listener on port " + port, failure);
        }
    }

    @Override public void shutdownGracefully() {
        if (listener != null) listener.close().syncUninterruptibly();
        if (group != null) group.shutdownGracefully(0, 5, TimeUnit.SECONDS).syncUninterruptibly();
    }

    @Override public int boundPort() {
        return listener == null ? 0 : ((InetSocketAddress) listener.localAddress()).getPort();
    }

    @Override public boolean isActive() {
        return listener != null && listener.isActive();
    }
}
