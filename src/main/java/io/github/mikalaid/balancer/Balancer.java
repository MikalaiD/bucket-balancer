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
    private static final  Map<String, Integer> balanceMap = new ConcurrentHashMap<>();
    static {
        balanceMap.put("basket1", 0);
        balanceMap.put("basket2", 0);
        balanceMap.put("basket3", 0);
    }
    private final ReactiveMongoTemplate reactiveMongoTemplate;

    @Override
    public void channelRead(final ChannelHandlerContext ctx, final Object msg){
        balanceMap.entrySet().stream()
                .min(Map.Entry.comparingByValue())
                .ifPresent(entry -> {
            entry.setValue(entry.getValue() + 1);
            ctx.writeAndFlush(String.format("B1%03dB2%03dB3%03d%n", balanceMap.get("basket1"), balanceMap.get("basket2"), balanceMap.get("basket3")));
        });
//        ctx.close(); //10x slower if connection reused turned off
    }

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
