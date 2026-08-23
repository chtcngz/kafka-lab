package com.example.kafkalab.application.port.out;

import lombok.Getter;

import java.util.UUID;

/**
 * Event brokera yazılamadı.
 *
 * <p>Hangi eventin kaybedildiğini çağıranın bilmesi gerekir; bu yüzden
 * {@code eventId} istisnanın üzerinde taşınır.
 */
@Getter
public class OrderEventPublishFailedException extends RuntimeException {

    private final UUID eventId;

    public OrderEventPublishFailedException(UUID eventId, Throwable cause) {

        super("Sipariş eventi yayınlanamadı: " + eventId, cause);

        this.eventId = eventId;
    }
}
