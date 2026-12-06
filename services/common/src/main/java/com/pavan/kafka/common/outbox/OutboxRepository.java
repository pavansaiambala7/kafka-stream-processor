package com.pavan.kafka.common.outbox;

import java.time.Instant;
import java.util.List;
import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.data.jpa.repository.Modifying;
import org.springframework.data.jpa.repository.Query;
import org.springframework.data.repository.query.Param;

public interface OutboxRepository extends JpaRepository<OutboxMessage, Long> {

    /**
     * Locks the oldest unsent messages. SKIP LOCKED lets several instances of a
     * service relay in parallel without sending the same message twice.
     */
    @Query(value = """
            SELECT * FROM outbox_messages
            WHERE published_at IS NULL
            ORDER BY id
            LIMIT :limit
            FOR UPDATE SKIP LOCKED
            """, nativeQuery = true)
    List<OutboxMessage> lockUnpublished(@Param("limit") int limit);

    @Modifying
    @Query("DELETE FROM OutboxMessage m WHERE m.publishedAt < :before")
    int deletePublishedBefore(@Param("before") Instant before);
}
