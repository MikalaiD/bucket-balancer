package io.github.mikalaid.balancer;

import io.netty.channel.ChannelHandlerContext;
import io.netty.channel.ChannelInboundHandlerAdapter;
import lombok.AllArgsConstructor;
import org.springframework.context.annotation.Scope;
import org.springframework.data.mongodb.core.ChangeStreamOptions;
import org.springframework.stereotype.Component;

import java.util.Map;

@Component
@Scope("prototype")
@AllArgsConstructor
public class Balancer extends ChannelInboundHandlerAdapter {

    private final BalanceReadWriteStateAdapter balanceReadWriteStatePort;
    @Override
    public void channelRead(final ChannelHandlerContext ctx, final Object msg){
        final var balanceString = balanceReadWriteStatePort.incrementAndGetBalanceString();
        ctx.writeAndFlush(balanceString);
        ctx.close(); //10x slower if connection reused turned off
    }
}
