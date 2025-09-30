package io.github.mikalaid.balancer;

import lombok.AllArgsConstructor;

import java.util.Map;

@AllArgsConstructor
public class BalanceEntry implements Map.Entry<String, Integer> {
    private final String key;
    private Integer value;

    @Override
    public String getKey() {
        return key;
    }

    @Override
    public Integer getValue() {
        return value;
    }

    @Override
    public Integer setValue(Integer value) {
        Integer oldValue = this.value;
        this.value = value;
        return oldValue;
    }
}
