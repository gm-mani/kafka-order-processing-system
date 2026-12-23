package com.mani.producer.service;

import com.mani.producer.cache.OrderCache;
import com.mani.producer.exception.OrderNotFoundException;
import com.mani.producer.model.OrderResponse;
import com.mani.producer.repository.OrderRepository;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.stereotype.Service;

import java.util.Optional;

@Service
@RequiredArgsConstructor
@Slf4j
public class OrderQueryService {

    private final OrderCache orderCache;
    private final OrderRepository orderRepository;

    public OrderResponse getOrder(String orderId) {
        Optional<OrderResponse> cached = orderCache.get(orderId);
        if (cached.isPresent()) {
            log.debug("Cache HIT for order {}", orderId);
            return cached.get();
        }

        log.debug("Cache MISS for order {}", orderId);
        OrderResponse order = orderRepository.findById(orderId)
                .map(OrderResponse::from)
                .orElseThrow(() -> new OrderNotFoundException(orderId));

        orderCache.put(order);
        return order;
    }
}