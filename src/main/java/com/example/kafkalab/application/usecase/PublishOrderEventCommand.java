package com.example.kafkalab.application.usecase;

import com.example.kafkalab.domain.model.OrderEventType;
import com.example.kafkalab.domain.model.OrderId;

/**
 * {@link PublishOrderEventUseCase} girdisi.
 *
 * <p>Alanlar domain tipleridir; dolayısıyla "boş orderId" gibi hatalar
 * use case'e girmeden, adapter sınırında yakalanır.
 */
public record PublishOrderEventCommand(
        OrderId orderId,
        OrderEventType eventType
) {

    public PublishOrderEventCommand {

        if (orderId == null) {
            throw new IllegalArgumentException("orderId zorunludur");
        }

        if (eventType == null) {
            throw new IllegalArgumentException("eventType zorunludur");
        }
    }
}
