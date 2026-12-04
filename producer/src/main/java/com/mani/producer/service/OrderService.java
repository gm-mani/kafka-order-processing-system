package com.mani.producer.service;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.mani.producer.entity.Order;
import com.mani.producer.entity.OrderStatus;
import com.mani.producer.entity.OutboxEvent;
import com.mani.producer.entity.OutboxStatus;
import com.mani.producer.exception.InvalidStatusTransitionException;
import com.mani.producer.exception.OrderNotFoundException;
import com.mani.producer.model.OrderEventPayload;
import com.mani.producer.model.OrderRequest;
import com.mani.producer.repository.OrderRepository;
import com.mani.producer.repository.OutboxRepository;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import java.math.BigDecimal;
import java.time.LocalDateTime;
import java.util.UUID;

@Service
@RequiredArgsConstructor
@Slf4j
public class OrderService {

    private final OrderRepository orderRepository;
    private final OutboxRepository outboxRepository;
    private final ObjectMapper objectMapper;

    private static final String DEFAULT_CURRENCY = "INR";

    @Transactional
    public void createOrder(OrderRequest request) {

        BigDecimal price = request.getPrice().setScale(2);

        Order order = new Order();
        order.setOrderId(request.getOrderId());
        order.setProductName(request.getProductName());
        order.setPrice(price);
        order.setStatus(OrderStatus.CREATED);
        order.setVersion(1);
        order.setCreatedAt(LocalDateTime.now());

        orderRepository.save(order);
        log.debug("Order saved to database with ID: {}", order.getOrderId());

        writeOutboxEvent(order);
    }

    @Transactional
    public Order changeStatus(String orderId, OrderStatus target) {
        Order order = orderRepository.findByIdForUpdate(orderId)
                .orElseThrow(() -> new OrderNotFoundException(orderId));

        OrderStatus current = order.getStatus();
        if (!current.canTransitionTo(target)) {
            throw new InvalidStatusTransitionException(orderId, current, target);
        }

        order.setStatus(target);
        order.setVersion(order.getVersion() + 1);
        log.info("Order {} moved {} -> {} (version {})", orderId, current, target, order.getVersion());

        writeOutboxEvent(order);
        return order;
    }

    private void writeOutboxEvent(Order order) {
        String eventId = UUID.randomUUID().toString();
        String eventType = order.getStatus().eventType();

        OrderEventPayload payload = OrderEventPayload.builder()
                .eventId(eventId)
                .orderId(order.getOrderId())
                .productName(order.getProductName())
                .price(order.getPrice().toPlainString())
                .currency(DEFAULT_CURRENCY)
                .eventType(eventType)
                .version(order.getVersion())
                .build();

        String json;
        try {
            json = objectMapper.writeValueAsString(payload);
        } catch (JsonProcessingException e) {
            log.error("Error serializing {} for order {}: {}", eventType, order.getOrderId(), e.getMessage());
            throw new IllegalStateException("Could not serialize order event for " + order.getOrderId(), e);
        }

        OutboxEvent event = new OutboxEvent();
        event.setEventId(eventId);
        event.setAggregateId(order.getOrderId());
        event.setEventType(eventType);
        event.setPayload(json);
        event.setStatus(OutboxStatus.PENDING);
        event.setCreatedAt(LocalDateTime.now());

        outboxRepository.save(event);
        log.debug("Outbox {} written for order {} (version {}, event {})",
                eventType, order.getOrderId(), order.getVersion(), eventId);
    }
}