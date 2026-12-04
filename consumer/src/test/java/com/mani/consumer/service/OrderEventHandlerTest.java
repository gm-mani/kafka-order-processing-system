package com.mani.consumer.service;

import com.mani.consumer.entity.OrderProjection;
import com.mani.consumer.repository.OrderProjectionRepository;
import com.mani.consumer.repository.ProcessedOrderRepository;
import com.mani.consumer.service.OrderEventHandler.Result;
import com.mani.kafka.avro.OrderCreatedEvent;
import com.mani.kafka.avro.OrderEventType;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.data.jpa.test.autoconfigure.DataJpaTest;
import org.springframework.context.annotation.Import;

import java.util.UUID;

import static com.mani.kafka.avro.OrderEventType.*;
import static org.assertj.core.api.Assertions.assertThat;

@DataJpaTest(properties = "spring.test.database.replace=none")
@Import(OrderEventHandler.class)
class OrderEventHandlerTest {

    @Autowired
    OrderEventHandler handler;

    @Autowired
    OrderProjectionRepository projections;

    @Autowired
    ProcessedOrderRepository processed;

    private static String newOrderId() {
        return "test-" + UUID.randomUUID();
    }

    private static OrderCreatedEvent event(String orderId, OrderEventType type, long version) {
        return OrderCreatedEvent.newBuilder()
                .setEventId(UUID.randomUUID().toString())
                .setOrderId(orderId)
                .setProductName("Laptop")
                .setPrice("999.99")
                .setCurrency("INR")
                .setEventType(type)
                .setVersion(version)
                .build();
    }

    private OrderProjection projection(String orderId) {
        return projections.findById(orderId).orElseThrow();
    }

    @Test
    void eventsInOrder_endShippedAtVersion3() {
        String id = newOrderId();

        assertThat(handler.handle(event(id, ORDER_CREATED, 1))).isEqualTo(Result.APPLIED);
        assertThat(handler.handle(event(id, ORDER_CONFIRMED, 2))).isEqualTo(Result.APPLIED);
        assertThat(handler.handle(event(id, ORDER_SHIPPED, 3))).isEqualTo(Result.APPLIED);

        assertThat(projection(id).getStatus()).isEqualTo("SHIPPED");
        assertThat(projection(id).getLastVersion()).isEqualTo(3);
    }

    @Test
    void staleVersionArrivingLate_doesNotOverwriteNewerState() {
        String id = newOrderId();

        assertThat(handler.handle(event(id, ORDER_SHIPPED, 3))).isEqualTo(Result.APPLIED);
        assertThat(handler.handle(event(id, ORDER_CONFIRMED, 2))).isEqualTo(Result.STALE);

        assertThat(projection(id).getStatus()).isEqualTo("SHIPPED");
        assertThat(projection(id).getLastVersion()).isEqualTo(3);
    }

    @Test
    void sameVersionWithANewEventId_isTreatedAsStale() {
        String id = newOrderId();

        handler.handle(event(id, ORDER_CONFIRMED, 2));

        assertThat(handler.handle(event(id, ORDER_CANCELLED, 2))).isEqualTo(Result.STALE);
        assertThat(projection(id).getStatus()).isEqualTo("CONFIRMED");
    }

    @Test
    void sameEventIdTwice_hasOneEffect() {
        String id = newOrderId();
        OrderCreatedEvent created = event(id, ORDER_CREATED, 1);

        assertThat(handler.handle(created)).isEqualTo(Result.APPLIED);
        assertThat(handler.handle(created)).isEqualTo(Result.DUPLICATE);

        assertThat(processed.countByOrderId(id)).isEqualTo(1);
        assertThat(projection(id).getLastVersion()).isEqualTo(1);
    }
}