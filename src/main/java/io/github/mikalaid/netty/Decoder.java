package io.github.mikalaid.netty;

import io.netty.buffer.ByteBuf;
import io.netty.channel.ChannelHandlerContext;
import io.netty.handler.codec.ByteToMessageDecoder;

import java.util.List;

public class Decoder extends ByteToMessageDecoder {

    @Override
    protected void decode(final ChannelHandlerContext channelHandlerContext, final ByteBuf byteBuf, final List<Object> out) {
        out.add(byteBuf.readString(byteBuf.readableBytes(), java.nio.charset.StandardCharsets.UTF_8));
    }
}