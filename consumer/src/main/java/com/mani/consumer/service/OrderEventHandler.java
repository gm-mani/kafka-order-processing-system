package com.mani.consumer.service;

import com.mani.consumer.repository.OrderProjectionRepository;
import com.mani.consumer.repository.ProcessedOrderRepository;
import com.mani.kafka.avro.OrderCreatedEvent;
import com.mani.kafka.avro.OrderEventType;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

@Service
@RequiredArgsConstructor
@Slf4j
public class OrderEventHandler {

    public enum Result { APPLIED, STALE, DUPLICATE }

    private final ProcessedOrderRepository processedRepository;
    private final OrderProjectionRepository projectionRepository;

    @Transactional
    public Result handle(OrderCreatedEvent event) {
        String eventId = event.getEventId();
        String orderId = event.getOrderId();
        long version = event.getVersion();

        if (processedRepository.insertIfAbsent(eventId, orderId) == 0) {
            log.info("Duplicate event {} for order {}, skipping", eventId, orderId);
            return Result.DUPLICATE;
        }

        String status = statusFor(event.getEventType());
        if (projectionRepository.applyIfNewer(orderId, status, version) == 0) {
            long current = projectionRepository.findById(orderId)
                    .map(p -> p.getLastVersion())
                    .orElse(-1L);
            log.warn("Stale event {} for order {}: {} v{} ignored, projection already at v{}",
                    eventId, orderId, event.getEventType(), version, current);
            return Result.STALE;
        }

        log.info("Order {} projection -> {} (v{})", orderId, status, version);
        return Result.APPLIED;
    }

    static String statusFor(OrderEventType type) {
        return switch (type) {
            case ORDER_CREATED -> "CREATED";
            case ORDER_CONFIRMED -> "CONFIRMED";
            case ORDER_SHIPPED -> "SHIPPED";
            case ORDER_CANCELLED -> "CANCELLED";
        };
    }
}