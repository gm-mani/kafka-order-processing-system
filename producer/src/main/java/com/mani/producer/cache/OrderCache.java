package com.mani.producer.cache;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.mani.producer.model.OrderResponse;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.dao.DataAccessException;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.stereotype.Component;

import java.time.Duration;
import java.util.Optional;

@Component
@Slf4j
public class OrderCache {

    private static final String KEY_PREFIX = "order:";

    private final StringRedisTemplate redis;
    private final ObjectMapper objectMapper;
    private final Duration ttl;

    public OrderCache(StringRedisTemplate redis,
                      ObjectMapper objectMapper,
                      @Value("${cache.orders.ttl}") Duration ttl) {
        this.redis = redis;
        this.objectMapper = objectMapper;
        this.ttl = ttl;
    }

    public Optional<OrderResponse> get(String orderId) {
        try {
            String json = redis.opsForValue().get(KEY_PREFIX + orderId);
            if (json == null) {
                return Optional.empty();
            }
            return Optional.of(objectMapper.readValue(json, OrderResponse.class));
        } catch (DataAccessException | JsonProcessingException e) {
            log.warn("Cache read failed for order {}, using the database: {}", orderId, e.getMessage());
            return Optional.empty();
        }
    }

    public void put(OrderResponse order) {
        try {
            String json = objectMapper.writeValueAsString(order);
            redis.opsForValue().set(KEY_PREFIX + order.orderId(), json, ttl);
        } catch (DataAccessException | JsonProcessingException e) {
            log.warn("Cache write failed for order {}: {}", order.orderId(), e.getMessage());
        }
    }
}