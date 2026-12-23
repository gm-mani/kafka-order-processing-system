package com.mani.producer.model;

import com.mani.producer.entity.Order;
import com.mani.producer.entity.OrderStatus;

import java.math.BigDecimal;

public record OrderResponse(
        String orderId,
        String productName,
        BigDecimal price,
        OrderStatus status,
        long version
) {
    public static OrderResponse from(Order order) {
        return new OrderResponse(
                order.getOrderId(),
                order.getProductName(),
                order.getPrice(),
                order.getStatus(),
                order.getVersion()
        );
    }
}
