package io.github.mikalaid.balancer;

import com.mongodb.client.model.changestream.OperationType;
import lombok.extern.slf4j.Slf4j;
import org.springframework.data.mongodb.core.ChangeStreamOptions;
import org.springframework.data.mongodb.core.ReactiveMongoTemplate;
import org.springframework.data.mongodb.core.query.Criteria;
import org.springframework.data.mongodb.core.query.Query;
import org.springframework.data.mongodb.core.query.Update;
import org.springframework.stereotype.Component;
import reactor.util.retry.Retry;

import java.time.Duration;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.ConcurrentHashMap;

@Component
@Slf4j
public class BalanceReadWriteStateAdapter {
    private static final String BALANCE_ID = "2a131fb6-a3ac-4dcf-8f9c-ddd930d52f6f";
    private final Map<String, Integer> internalState;
    private final ReactiveMongoTemplate reactiveMongoTemplate;

    public BalanceReadWriteStateAdapter(final ReactiveMongoTemplate reactiveMongoTemplate) {
        this.internalState = new ConcurrentHashMap<>();
        this.reactiveMongoTemplate = reactiveMongoTemplate;
        loadInitialBalanceLoosely();
        subscribeToChange();
    }

    public String incrementAndGetBalanceString() {
        final var minKey = internalState.entrySet().stream()
                .min(Map.Entry.comparingByValue())
                .map(Map.Entry::getKey)
                .orElseThrow(() -> new IllegalStateException("No balance state found"));
        reactiveMongoTemplate.updateFirst(
                            Query.query(Criteria.where("_id").is(BALANCE_ID)),
                            new Update().inc(minKey, 1), BalanceDocument.class)
                    .doOnError(Throwable::printStackTrace)
                    .subscribe();
        return String.format("A%04dB%04dC%04d%n",
                internalState.get(BalanceDocument.Fields.A) + (minKey.equals(BalanceDocument.Fields.A) ? 1 : 0),
                internalState.get(BalanceDocument.Fields.B) + (minKey.equals(BalanceDocument.Fields.B) ? 1 : 0),
                internalState.get(BalanceDocument.Fields.C) + (minKey.equals(BalanceDocument.Fields.C) ? 1 : 0));
    }

    private void loadInitialBalanceLoosely() {
        final var query = new Query().addCriteria(Criteria.where("_id").is(BALANCE_ID));
        reactiveMongoTemplate.find(query, BalanceDocument.class)
                .doOnNext(balanceState -> internalState.putAll(balanceState.getBalance()))
                .doOnError(Throwable::printStackTrace)
                .subscribe();
    }

    private void subscribeToChange() {
        reactiveMongoTemplate.changeStream("test_db", "test_collection", ChangeStreamOptions.builder().build(), LinkedHashMap.class)
                .filter(changeEvent->OperationType.UPDATE.equals(changeEvent.getOperationType()))
                .doOnNext(changeEvent ->
                    Objects.requireNonNull(Objects.requireNonNull(changeEvent.getRaw().getUpdateDescription()).getUpdatedFields()).forEach((key, value) -> {
                        if (value.isInt32()) {
                            internalState.put(key, value.asInt32().getValue());
                        }
                    })
                )
                .doOnError(error -> log.warn("Change stream error, will retry: {}", error.getMessage()))
                .retryWhen(Retry.backoff(Long.MAX_VALUE, Duration.ofSeconds(1))
                        .maxBackoff(Duration.ofMinutes(1)))
                .subscribe();
    }
}
