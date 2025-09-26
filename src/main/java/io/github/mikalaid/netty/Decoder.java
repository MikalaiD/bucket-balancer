package io.github.mikalaid.netty;

import io.netty.buffer.ByteBuf;
import io.netty.channel.ChannelHandlerContext;
import io.netty.handler.codec.ByteToMessageDecoder;
import org.springframework.context.annotation.Scope;
import org.springframework.stereotype.Component;

import java.util.List;

@Component
@Scope("prototype")
public class Decoder extends ByteToMessageDecoder {

    @Override
    protected void decode(final ChannelHandlerContext channelHandlerContext, final ByteBuf byteBuf, final List<Object> out) {
        out.add(byteBuf.readString(byteBuf.readableBytes(), java.nio.charset.StandardCharsets.UTF_8));
    }
}