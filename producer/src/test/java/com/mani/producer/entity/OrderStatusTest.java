package com.mani.producer.entity;

import org.junit.jupiter.api.Test;

import static com.mani.producer.entity.OrderStatus.*;
import static org.assertj.core.api.Assertions.assertThat;

class OrderStatusTest {

    @Test
    void allowedTransitions() {
        assertThat(CREATED.canTransitionTo(CONFIRMED)).isTrue();
        assertThat(CREATED.canTransitionTo(CANCELLED)).isTrue();
        assertThat(CONFIRMED.canTransitionTo(SHIPPED)).isTrue();
        assertThat(CONFIRMED.canTransitionTo(CANCELLED)).isTrue();
    }

    @Test
    void forbiddenTransitions() {
        assertThat(CREATED.canTransitionTo(SHIPPED)).isFalse();
        assertThat(CREATED.canTransitionTo(CREATED)).isFalse();
        assertThat(SHIPPED.canTransitionTo(CANCELLED)).isFalse();
        assertThat(CANCELLED.canTransitionTo(CONFIRMED)).isFalse();
    }
}