package io.github.mikalaid.balancer;

import lombok.experimental.FieldNameConstants;
import org.springframework.data.annotation.Id;
import org.springframework.data.mongodb.core.mapping.Document;

import java.util.Map;

@Document(collection = "test_collection")
@FieldNameConstants
public class BalanceDocument {
    @Id
    private String id;
    private Integer A;
    private Integer B;
    private Integer C;

    public Map<String, Integer> getBalance() {
        return Map.of(
                Fields.A, A,
                Fields.B, B,
                Fields.C, C
        );
    }
}
