package io.github.mikalaid.netty;

import io.netty.buffer.ByteBuf;
import io.netty.channel.ChannelHandlerContext;
import io.netty.handler.codec.MessageToByteEncoder;

public class Encoder extends MessageToByteEncoder<String> {
    @Override
    protected void encode(final ChannelHandlerContext ctx, final String msg, final ByteBuf byteBuf) {
        byteBuf.writeCharSequence(msg, java.nio.charset.StandardCharsets.UTF_8);
    }
}
