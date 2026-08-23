package com.example.kafkalab.domain.model;

import com.example.kafkalab.domain.exception.InvalidOrderEventException;
import lombok.EqualsAndHashCode;
import lombok.Getter;
import lombok.ToString;

import java.time.Instant;
import java.util.UUID;

/**
 * Laboratuvarın domain modeli — sipariş eventi.
 *
 * <p>Anemik bir veri taşıyıcısı değildir: kendi kurallarını kurucusunda
 * doğrular ve bir teslim denemesinde başarılı olup olmayacağına
 * {@link #ensureProcessable(DeliveryAttempt)} ile kendisi karar verir.
 * Application servisi bu kararı kopyalamaz, yalnızca tetikler.
 *
 * <p>Bu sınıf hiçbir framework tipine bağlı değildir. Kafka'nın gördüğü
 * JSON sözleşmesi ayrı bir tiptir
 * ({@code com.example.kafkalab.infrastructure.messaging.OrderEventMessage});
 * böylece wire formatı değiştiğinde domain değişmez.
 */
@Getter
@EqualsAndHashCode
@ToString
public final class OrderEvent {

    /**
     * Üretilen yeni eventlerin şema sürümü. Sözleşme kırıldığında artar.
     */
    public static final int CURRENT_SCHEMA_VERSION = 1;

    private final UUID eventId;
    private final int schemaVersion;
    private final OrderEventType eventType;
    private final OrderId orderId;
    private final Instant occurredAt;

    private OrderEvent(
            UUID eventId,
            int schemaVersion,
            OrderEventType eventType,
            OrderId orderId,
            Instant occurredAt) {

        this.eventId = require(eventId, "eventId");
        this.eventType = require(eventType, "eventType");
        this.orderId = require(orderId, "orderId");
        this.occurredAt = require(occurredAt, "occurredAt");

        if (schemaVersion < 1) {
            throw new InvalidOrderEventException(
                    "schemaVersion 1'den küçük olamaz: " + schemaVersion
            );
        }

        this.schemaVersion = schemaVersion;
    }

    /**
     * Sisteme yeni giren bir event üretir; kimliği ve şema sürümü burada
     * atanır.
     */
    public static OrderEvent issue(
            OrderId orderId,
            OrderEventType eventType,
            Instant occurredAt) {

        return new OrderEvent(
                UUID.randomUUID(),
                CURRENT_SCHEMA_VERSION,
                eventType,
                orderId,
                occurredAt
        );
    }

    /**
     * Daha önce üretilmiş bir eventi (örneğin Kafka'dan okunan bir mesajı)
     * domain modeline geri yükler.
     */
    public static OrderEvent restore(
            UUID eventId,
            int schemaVersion,
            OrderEventType eventType,
            OrderId orderId,
            Instant occurredAt) {

        return new OrderEvent(
                eventId,
                schemaVersion,
                eventType,
                orderId,
                occurredAt
        );
    }

    /**
     * Bu teslim denemesinde eventin işlenip işlenemeyeceğine karar verir.
     *
     * @throws com.example.kafkalab.domain.exception.TemporaryOrderServiceException
     *         geçici hata; yeniden denenmelidir
     * @throws InvalidOrderEventException
     *         kalıcı hata; yeniden denemek sonucu değiştirmez
     */
    public void ensureProcessable(DeliveryAttempt attempt) {

        if (attempt == null) {
            throw new IllegalArgumentException(
                    "Teslim denemesi zorunludur"
            );
        }

        orderId.scenario().verify(this, attempt);
    }

    public boolean isOfType(OrderEventType type) {
        return eventType == type;
    }

    /**
     * @return aynı siparişin eventlerini aynı partition'a düşüren anahtar
     */
    public String partitionKey() {
        return orderId.getValue();
    }

    private static <T> T require(T value, String field) {

        if (value == null) {
            throw new InvalidOrderEventException(field + " zorunludur");
        }

        return value;
    }
}
