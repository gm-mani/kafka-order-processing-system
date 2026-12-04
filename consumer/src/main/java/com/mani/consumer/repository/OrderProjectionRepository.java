package com.mani.consumer.repository;

import com.mani.consumer.entity.OrderProjection;
import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.data.jpa.repository.Modifying;
import org.springframework.data.jpa.repository.Query;
import org.springframework.data.repository.query.Param;
import org.springframework.transaction.annotation.Transactional;

public interface OrderProjectionRepository extends JpaRepository<OrderProjection, String> {

    // Returns 1 if the event was applied, 0 if the stored version was already the same or newer.
    @Modifying(flushAutomatically = true, clearAutomatically = true)
    @Transactional
    @Query(value = """
            INSERT INTO order_projection (order_id, status, last_version, updated_at)
            VALUES (:orderId, :status, :version, CURRENT_TIMESTAMP)
            ON CONFLICT (order_id) DO UPDATE
               SET status       = EXCLUDED.status,
                   last_version = EXCLUDED.last_version,
                   updated_at   = EXCLUDED.updated_at
             WHERE order_projection.last_version < EXCLUDED.last_version
            """, nativeQuery = true)
    int applyIfNewer(@Param("orderId") String orderId,
                     @Param("status") String status,
                     @Param("version") long version);
}