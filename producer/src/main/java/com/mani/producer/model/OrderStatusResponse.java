package com.mani.producer.model;

import com.mani.producer.entity.OrderStatus;

public record OrderStatusResponse(String orderId, OrderStatus status, long version) {
}