package io.github.mikalaid.balancer;

import io.netty.channel.ChannelHandlerContext;
import io.netty.channel.ChannelInboundHandlerAdapter;
import org.springframework.context.annotation.Scope;
import org.springframework.data.mongodb.core.ChangeStreamOptions;
import org.springframework.data.mongodb.core.ReactiveMongoTemplate;
import org.springframework.stereotype.Component;

import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;

@Component
@Scope("prototype")
public class Balancer extends ChannelInboundHandlerAdapter {
    private final ReactiveMongoTemplate reactiveMongoTemplate;

    @Override
    public void channelRead(final ChannelHandlerContext ctx, final Object msg) throws Exception {
        ctx.writeAndFlush("Hello from Balancer");
    }

    private final Map<String, Integer> balanceMap = new ConcurrentHashMap<>();

    public Balancer(final ReactiveMongoTemplate reactiveMongoTemplate) {
        this.reactiveMongoTemplate = reactiveMongoTemplate;
        subscribeToChange();
    }



    private void subscribeToChange() {
        reactiveMongoTemplate.changeStream("test_db", "test_collection", ChangeStreamOptions.builder().build(), Map.Entry.class)
                .doOnNext(System.out::println)
                .subscribe();
    }
}
