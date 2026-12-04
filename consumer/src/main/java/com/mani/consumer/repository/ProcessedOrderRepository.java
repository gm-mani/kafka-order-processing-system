package com.mani.consumer.repository;

import com.mani.consumer.entity.ProcessedOrder;
import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.data.jpa.repository.Modifying;
import org.springframework.data.jpa.repository.Query;
import org.springframework.data.repository.query.Param;
import org.springframework.transaction.annotation.Transactional;

public interface ProcessedOrderRepository extends JpaRepository<ProcessedOrder, String> {

    // Returns 1 for a new event id, 0 for a duplicate. Never throws on a duplicate.
    @Modifying
    @Transactional
    @Query(value = """
            INSERT INTO processed_events (event_id, order_id, processed_at)
            VALUES (:eventId, :orderId, CURRENT_TIMESTAMP)
            ON CONFLICT (event_id) DO NOTHING
            """, nativeQuery = true)
    int insertIfAbsent(@Param("eventId") String eventId, @Param("orderId") String orderId);

    long countByOrderId(String orderId);
}