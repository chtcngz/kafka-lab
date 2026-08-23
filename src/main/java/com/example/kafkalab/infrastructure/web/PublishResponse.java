package com.example.kafkalab.infrastructure.web;

import com.example.kafkalab.application.support.PublishReceipt;

import java.util.UUID;

/**
 * REST cevabı — dışarıya verilen sözleşme.
 *
 * <p>Domain modelinden ayrıdır: domain değiştiğinde API sözleşmesi
 * kendiliğinden değişmez.
 *
 * @param success   gönderim başarılı mı
 * @param code      makine tarafından okunabilir sonuç kodu
 * @param message   insan tarafından okunabilir açıklama
 * @param eventId   üretilen eventin kimliği; başarısızlıkta da döner
 * @param topic     başarılıysa eventin yazıldığı topic
 * @param partition başarılıysa partition
 * @param offset    başarılıysa offset
 */
public record PublishResponse(
        boolean success,
        String code,
        String message,
        UUID eventId,
        String topic,
        Integer partition,
        Long offset
) {

    static PublishResponse published(PublishReceipt receipt) {

        return new PublishResponse(
                true,
                "EVENT_PUBLISHED",
                "Sipariş eventi gönderildi.",
                receipt.eventId(),
                receipt.topic(),
                receipt.partition(),
                receipt.offset()
        );
    }

    static PublishResponse publishFailed(UUID eventId) {

        return new PublishResponse(
                false,
                "KAFKA_PUBLISH_FAILED",
                "Sipariş eventi gönderilemedi.",
                eventId,
                null,
                null,
                null
        );
    }

    static PublishResponse rejected(String message) {

        return new PublishResponse(
                false,
                "INVALID_ORDER_EVENT",
                message,
                null,
                null,
                null,
                null
        );
    }
}
