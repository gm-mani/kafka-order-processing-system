package com.mani.producer.entity;

import java.util.EnumSet;
import java.util.Map;
import java.util.Set;

public enum OrderStatus {
    CREATED,
    CONFIRMED,
    SHIPPED,
    CANCELLED;

    private static final Map<OrderStatus, Set<OrderStatus>> ALLOWED = Map.of(
            CREATED, EnumSet.of(CONFIRMED, CANCELLED),
            CONFIRMED, EnumSet.of(SHIPPED, CANCELLED),
            SHIPPED, EnumSet.noneOf(OrderStatus.class),
            CANCELLED, EnumSet.noneOf(OrderStatus.class)
    );

    public boolean canTransitionTo(OrderStatus target) {
        return ALLOWED.get(this).contains(target);
    }

    public String eventType() {
        return switch (this) {
            case CREATED -> "ORDER_CREATED";
            case CONFIRMED -> "ORDER_CONFIRMED";
            case SHIPPED -> "ORDER_SHIPPED";
            case CANCELLED -> "ORDER_CANCELLED";
        };
    }
}

