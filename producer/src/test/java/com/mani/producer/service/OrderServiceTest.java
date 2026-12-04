package com.mani.producer.service;


import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.mani.producer.entity.Order;
import com.mani.producer.entity.OrderStatus;
import com.mani.producer.entity.OutboxEvent;
import com.mani.producer.entity.OutboxStatus;
import com.mani.producer.exception.InvalidStatusTransitionException;
import com.mani.producer.exception.OrderNotFoundException;
import com.mani.producer.model.OrderRequest;
import com.mani.producer.repository.OrderRepository;
import com.mani.producer.repository.OutboxRepository;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.ArgumentCaptor;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;

import java.math.BigDecimal;
import java.time.LocalDateTime;
import java.util.Optional;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.*;

@ExtendWith(MockitoExtension.class)
public class OrderServiceTest {

    @Mock
    OrderRepository orderRepository;

    @Mock
    OutboxRepository outboxRepository;

    @Test
    public void createOrder_savesOneOrderAndOneOutboxRow_withMatchingEventId() throws JsonProcessingException {
        ObjectMapper objectMapper = new ObjectMapper();
        OrderService orderService = new OrderService(orderRepository, outboxRepository, objectMapper);

        orderService.createOrder(new OrderRequest("o-1", "Laptop", new BigDecimal("999.99")));

        ArgumentCaptor<Order> orderCaptor = ArgumentCaptor.forClass(Order.class);
        verify(orderRepository).save(orderCaptor.capture());

        ArgumentCaptor<OutboxEvent> outboxCaptor = ArgumentCaptor.forClass(OutboxEvent.class);
        verify(outboxRepository).save(outboxCaptor.capture());

        Order savedOrder = orderCaptor.getValue();
        OutboxEvent savedOutbox = outboxCaptor.getValue();

        assertThat(savedOrder.getOrderId()).isEqualTo("o-1");
        assertThat(savedOrder.getPrice()).isEqualByComparingTo("999.99");
        assertThat(savedOrder.getStatus()).isEqualTo(OrderStatus.CREATED);
        assertThat(savedOrder.getVersion()).isEqualTo(1);

        assertThat(savedOutbox.getAggregateId()).isEqualTo("o-1");
        assertThat(savedOutbox.getEventType()).isEqualTo("ORDER_CREATED");
        assertThat(savedOutbox.getStatus()).isEqualTo(OutboxStatus.PENDING);

        String eventIdInPayload = objectMapper
                .readTree(savedOutbox.getPayload())
                .get("eventId")
                .asText();
        assertThat(eventIdInPayload).isEqualTo(savedOutbox.getEventId());
        assertThat(objectMapper.readTree(savedOutbox.getPayload()).get("currency").asText()).isEqualTo("INR");
        assertThat(objectMapper.readTree(savedOutbox.getPayload()).get("version").asLong()).isEqualTo(1);

    }

    @Test
    void createOrder_throws_whenSerializationFails() throws Exception {
        ObjectMapper brokenMapper = mock(ObjectMapper.class);
        when(brokenMapper.writeValueAsString(any()))
                .thenThrow(new JsonProcessingException("boom") {
                });
        OrderService service = new OrderService(orderRepository, outboxRepository, brokenMapper);

        assertThatThrownBy(() -> service.createOrder(new OrderRequest("o-2", "Phone", new BigDecimal("999.99"))))
                .isInstanceOf(IllegalStateException.class)
                .hasCauseInstanceOf(JsonProcessingException.class);

        verify(outboxRepository, never()).save(any());
    }


    private Order existingOrder(String id, OrderStatus status, long version) {
        Order order = new Order();
        order.setOrderId(id);
        order.setProductName("Laptop");
        order.setPrice(new BigDecimal("999.99"));
        order.setStatus(status);
        order.setVersion(version);
        order.setCreatedAt(LocalDateTime.now());
        return order;
    }

    @Test
    void changeStatus_bumpsVersion_andWritesOutboxRowWithThatVersion() throws Exception {
        ObjectMapper objectMapper = new ObjectMapper();
        OrderService service = new OrderService(orderRepository, outboxRepository, objectMapper);
        when(orderRepository.findByIdForUpdate("o-1"))
                .thenReturn(Optional.of(existingOrder("o-1", OrderStatus.CREATED, 1)));

        Order result = service.changeStatus("o-1", OrderStatus.CONFIRMED);

        assertThat(result.getStatus()).isEqualTo(OrderStatus.CONFIRMED);
        assertThat(result.getVersion()).isEqualTo(2);

        ArgumentCaptor<OutboxEvent> outboxCaptor = ArgumentCaptor.forClass(OutboxEvent.class);
        verify(outboxRepository).save(outboxCaptor.capture());
        OutboxEvent row = outboxCaptor.getValue();
        assertThat(row.getEventType()).isEqualTo("ORDER_CONFIRMED");
        assertThat(row.getAggregateId()).isEqualTo("o-1");
        assertThat(objectMapper.readTree(row.getPayload()).get("version").asLong()).isEqualTo(2);
        assertThat(objectMapper.readTree(row.getPayload()).get("eventType").asText()).isEqualTo("ORDER_CONFIRMED");
    }

    @Test
    void changeStatus_rejectsInvalidTransition_andWritesNothing() {
        OrderService service = new OrderService(orderRepository, outboxRepository, new ObjectMapper());
        Order order = existingOrder("o-1", OrderStatus.CREATED, 1);
        when(orderRepository.findByIdForUpdate("o-1")).thenReturn(Optional.of(order));

        assertThatThrownBy(() -> service.changeStatus("o-1", OrderStatus.SHIPPED))
                .isInstanceOf(InvalidStatusTransitionException.class);

        assertThat(order.getStatus()).isEqualTo(OrderStatus.CREATED);
        assertThat(order.getVersion()).isEqualTo(1);
        verify(outboxRepository, never()).save(any());
    }

    @Test
    void changeStatus_unknownOrder_throwsNotFound() {
        OrderService service = new OrderService(orderRepository, outboxRepository, new ObjectMapper());
        when(orderRepository.findByIdForUpdate("missing")).thenReturn(Optional.empty());

        assertThatThrownBy(() -> service.changeStatus("missing", OrderStatus.CONFIRMED))
                .isInstanceOf(OrderNotFoundException.class);
        verify(outboxRepository, never()).save(any());
    }

}