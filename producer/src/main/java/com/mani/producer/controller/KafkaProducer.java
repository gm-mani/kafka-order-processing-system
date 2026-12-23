package com.mani.producer.controller;


import com.mani.producer.entity.Order;
import com.mani.producer.model.OrderRequest;
import com.mani.producer.model.OrderResponse;
import com.mani.producer.model.OrderStatusResponse;
import com.mani.producer.model.StatusChangeRequest;
import com.mani.producer.service.OrderQueryService;
import com.mani.producer.service.OrderService;
import jakarta.validation.Valid;
import lombok.extern.slf4j.Slf4j;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.*;

@RestController
@RequestMapping("/api")
@Slf4j
public class KafkaProducer {

    private final OrderService orderService;
    private final OrderQueryService orderQueryService;

    public KafkaProducer(OrderService orderService, OrderQueryService orderQueryService) {
        this.orderService = orderService;
        this.orderQueryService = orderQueryService;
    }

    @PostMapping("/createOrder")
    public ResponseEntity<String> createOrder(
            @Valid @RequestBody OrderRequest request
    ) {
        log.info("Received order creation request for product: {}", request.getProductName());
        orderService.createOrder(request);
        log.info("Order created successfully");
        return ResponseEntity.ok().body("Order created");
    }

    @PatchMapping("/orders/{orderId}/status")
    public ResponseEntity<OrderStatusResponse> changeStatus(
            @PathVariable String orderId,
            @Valid @RequestBody StatusChangeRequest request
    ) {
        log.info("Status change requested for order {}: {}", orderId, request.status());
        Order order = orderService.changeStatus(orderId, request.status());
        return ResponseEntity.ok(new OrderStatusResponse(order.getOrderId(), order.getStatus(), order.getVersion()));
    }

    @GetMapping("/orders/{orderId}")
    public ResponseEntity<OrderResponse> getOrder(@PathVariable String orderId) {
        return ResponseEntity.ok(orderQueryService.getOrder(orderId));
    }

}