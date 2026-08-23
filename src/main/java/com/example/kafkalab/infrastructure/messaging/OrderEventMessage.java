package com.example.kafkalab.infrastructure.messaging;

import com.example.kafkalab.domain.model.OrderEvent;
import com.example.kafkalab.domain.model.OrderEventType;
import com.example.kafkalab.domain.model.OrderId;

import java.time.Instant;
import java.util.UUID;

/**
 * Kafka'da taşınan JSON sözleşmesi (wire format).
 *
 * <p>Domain modeli {@link OrderEvent} ile bilerek ayrıdır. Sözleşme
 * dışarıya söz verilmiş bir şeydir: alan adları ve tipleri geriye dönük
 * uyumlu kalmalıdır. Domain modeli ise iç ihtiyaca göre serbestçe
 * değişebilmelidir — value object'ler eklenebilir, alanlar kapsüllenebilir.
 * Aradaki çeviri bu sınıfta, tek bir yerde durur.
 *
 * <p>Consumer tarafında bu tipin adı {@code application.yaml} içinde
 * {@code spring.json.value.default.type} olarak geçer; yeri değişirse
 * orası da güncellenmelidir.
 *
 * @param eventId       eventin tekil kimliği (idempotency anahtarı)
 * @param schemaVersion sözleşme sürümü
 * @param eventType     sipariş event tipi
 * @param orderId       sipariş kimliği; partition anahtarı
 * @param occurredAt    eventin üretildiği an
 */
public record OrderEventMessage(
        UUID eventId,
        int schemaVersion,
        OrderEventType eventType,
        String orderId,
        Instant occurredAt
) {

    public static OrderEventMessage from(OrderEvent event) {

        return new OrderEventMessage(
                event.getEventId(),
                event.getSchemaVersion(),
                event.getEventType(),
                event.getOrderId().getValue(),
                event.getOccurredAt()
        );
    }

    /**
     * Mesajı domain modeline çevirir.
     *
     * @throws com.example.kafkalab.domain.exception.InvalidOrderEventException
     *         mesaj sözleşmeye uymuyorsa; bu kalıcı bir hatadır ve event
     *         retry edilmeden DLT'ye gider
     */
    public OrderEvent toDomain() {

        return OrderEvent.restore(
                eventId,
                schemaVersion,
                eventType,
                OrderId.of(orderId),
                occurredAt
        );
    }
}
