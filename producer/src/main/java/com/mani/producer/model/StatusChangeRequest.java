package com.mani.producer.model;

import com.mani.producer.entity.OrderStatus;
import jakarta.validation.constraints.NotNull;

public record StatusChangeRequest(
        @NotNull(message = "status is required") OrderStatus status
) {
}