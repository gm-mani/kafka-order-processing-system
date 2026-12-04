package com.mani.producer.model;

import lombok.Builder;

@Builder
public record OrderEventPayload(
        String eventId,
        String orderId,
        String productName,
        String price,
        String currency,
        String eventType,
        Long version
) {
}