package com.example.kafkalab.application.port.in;

import com.example.kafkalab.domain.model.OrderEventType;
import com.example.kafkalab.domain.model.OrderId;

import java.util.UUID;

/**
 * {@link PublishOrderEventUseCase} girdisi.
 *
 * <p>Alanlar domain tipleridir; dolayısıyla "boş orderId" gibi hatalar
 * use case'e girmeden, adapter sınırında yakalanır.
 *
 * @param orderId   sipariş kimliği
 * @param eventType sipariş event tipi
 * @param eventId   yeniden yayınlanacak eventin kimliği; {@code null}
 *                  ise yeni bir kimlik üretilir. Ders 9'un duplicate
 *                  laboratuvarı aynı kimliği bilerek ikinci kez gönderir.
 */
public record PublishOrderEventCommand(
        OrderId orderId,
        OrderEventType eventType,
        UUID eventId
) {

    public PublishOrderEventCommand {

        if (orderId == null) {
            throw new IllegalArgumentException("orderId zorunludur");
        }

        if (eventType == null) {
            throw new IllegalArgumentException("eventType zorunludur");
        }
    }

    /**
     * Yeni bir event yayınlar; kimliği domain üretir.
     */
    public static PublishOrderEventCommand issue(
            OrderId orderId,
            OrderEventType eventType) {

        return new PublishOrderEventCommand(orderId, eventType, null);
    }

    /**
     * Daha önce yayınlanmış bir eventi aynı kimlikle tekrar yayınlar
     * (Ders 9 — duplicate teslimat deneyi).
     */
    public static PublishOrderEventCommand replay(
            OrderId orderId,
            OrderEventType eventType,
            UUID eventId) {

        if (eventId == null) {
            throw new IllegalArgumentException(
                    "Yeniden yayında eventId zorunludur"
            );
        }

        return new PublishOrderEventCommand(orderId, eventType, eventId);
    }

    /**
     * @return eventin yeni mi üretileceği
     */
    public boolean isNewEvent() {
        return eventId == null;
    }
}
