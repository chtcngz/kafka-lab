package com.example.kafkalab.infrastructure.persistence;

import com.example.kafkalab.application.support.IdempotentOrderEventHandlerPort;
import com.example.kafkalab.domain.model.OrderEvent;
import lombok.RequiredArgsConstructor;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.stereotype.Repository;
import org.springframework.transaction.annotation.Transactional;

import java.time.OffsetDateTime;
import java.time.ZoneOffset;

/**
 * Ders 9 — unique constraint yarış koşulunu PostgreSQL'e bırakarak inbox
 * kaydı ile örnek business yan etkisini aynı transaction'da uygular.
 */
@Repository
@RequiredArgsConstructor
public class IdempotentOrderEventPersistenceAdapter
        implements IdempotentOrderEventHandlerPort {

    private final JdbcClient jdbcClient;

    @Override
    @Transactional
    public boolean handleOnce(OrderEvent event, String consumerName) {

        int inserted = jdbcClient.sql("""
                        INSERT INTO processed_event (
                            event_id, consumer_name, processed_at
                        ) VALUES (:eventId, :consumerName, :processedAt)
                        ON CONFLICT (event_id) DO NOTHING
                        """)
                .param("eventId", event.getEventId())
                .param("consumerName", consumerName)
                .param("processedAt", OffsetDateTime.now(ZoneOffset.UTC))
                .update();

        if (inserted == 0) {
            return false;
        }

        jdbcClient.sql("""
                        INSERT INTO order_event_effect (
                            order_id, applied_event_count, updated_at
                        ) VALUES (:orderId, 1, :updatedAt)
                        ON CONFLICT (order_id) DO UPDATE SET
                            applied_event_count =
                                order_event_effect.applied_event_count + 1,
                            updated_at = EXCLUDED.updated_at
                        """)
                .param("orderId", event.partitionKey())
                .param("updatedAt", OffsetDateTime.now(ZoneOffset.UTC))
                .update();

        return true;
    }
}
