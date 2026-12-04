package com.mani.consumer.consumer;

import com.mani.consumer.service.OrderEventHandler;
import com.mani.kafka.avro.OrderCreatedEvent;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.kafka.annotation.BackOff;
import org.springframework.kafka.annotation.DltHandler;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.annotation.RetryableTopic;
import org.springframework.kafka.support.Acknowledgment;
import org.springframework.kafka.support.KafkaHeaders;
import org.springframework.messaging.handler.annotation.Header;
import org.springframework.stereotype.Component;

@Component
@Slf4j
@RequiredArgsConstructor
public class KafkaConsumer {

    private final OrderEventHandler handler;

    // NOTE on attempts = "3": this means 1 initial attempt + 2 retries (not 3 retries).
    @RetryableTopic(
            attempts = "3",
            backOff = @BackOff(delay = 1000, multiplier = 2),
            autoCreateTopics = "true"
    )
    @KafkaListener(topics = "orders-topic", groupId = "orders-group")
    public void consume(OrderCreatedEvent event,
                        Acknowledgment acknowledgment,
                        @Header(KafkaHeaders.RECEIVED_PARTITION) int partition,
                        @Header(KafkaHeaders.OFFSET) long offset) {

        if ("poison".contentEquals(event.getOrderId())) {
            throw new RuntimeException("cannot process this order: " + event.getOrderId());
        }

        log.info("Received {} v{} for order [{}] from partition [{}] offset [{}]",
                event.getEventType(), event.getVersion(), event.getOrderId(), partition, offset);

        OrderEventHandler.Result result = handler.handle(event);

        acknowledgment.acknowledge();
        log.info("Event {} for order {} handled as {}, offset committed",
                event.getEventId(), event.getOrderId(), result);
    }

    @DltHandler
    public void handleDlt(OrderCreatedEvent event,
                          @Header(KafkaHeaders.RECEIVED_PARTITION) int partition,
                          @Header(KafkaHeaders.OFFSET) long offset) {

        log.error("DLT: message parked for investigation — partition [{}] offset [{}]", partition, offset);
        log.error("DLT: order [orderId={}, eventId={}, type={}, version={}] — requires manual review",
                event.getOrderId(), event.getEventId(), event.getEventType(), event.getVersion());
    }
}