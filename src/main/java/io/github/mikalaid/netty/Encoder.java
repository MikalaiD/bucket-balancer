package io.github.mikalaid.netty;

import io.netty.buffer.ByteBuf;
import io.netty.channel.ChannelHandlerContext;
import io.netty.handler.codec.MessageToByteEncoder;
import org.springframework.context.annotation.Scope;
import org.springframework.stereotype.Component;

@Component
@Scope("prototype")
public class Encoder extends MessageToByteEncoder<String> {
    @Override
    protected void encode(final ChannelHandlerContext ctx, final String msg, final ByteBuf byteBuf) {
        byteBuf.writeCharSequence(msg, java.nio.charset.StandardCharsets.UTF_8);
    }
}
