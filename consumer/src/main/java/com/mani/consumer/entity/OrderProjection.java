package com.mani.consumer.entity;

import jakarta.persistence.Column;
import jakarta.persistence.Entity;
import jakarta.persistence.Id;
import jakarta.persistence.Table;
import lombok.Getter;

import java.time.LocalDateTime;

@Entity
@Table(name = "order_projection")
@Getter
public class OrderProjection {

    @Id
    @Column(name = "order_id")
    private String orderId;

    @Column(name = "status", nullable = false, length = 32)
    private String status;

    @Column(name = "last_version", nullable = false)
    private long lastVersion;

    @Column(name = "updated_at", nullable = false)
    private LocalDateTime updatedAt;

    protected OrderProjection() {
    }
}