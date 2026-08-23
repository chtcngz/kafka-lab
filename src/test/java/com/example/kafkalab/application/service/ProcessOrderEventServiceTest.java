package com.example.kafkalab.application.service;

import com.example.kafkalab.domain.exception.TemporaryOrderServiceException;
import com.example.kafkalab.domain.model.DeliveryAttempt;
import com.example.kafkalab.domain.model.OrderEvent;
import com.example.kafkalab.domain.model.OrderEventType;
import com.example.kafkalab.domain.model.OrderId;
import org.junit.jupiter.api.Test;

import java.time.Instant;

import static org.assertj.core.api.Assertions.assertThatCode;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Servisin kararı domain'e bıraktığını doğrular: kural servis içinde
 * kopyalanmış olsaydı bu testler domain testleriyle birlikte
 * güncellenmek zorunda kalırdı.
 */
class ProcessOrderEventServiceTest {

    private final ProcessOrderEventService service =
            new ProcessOrderEventService();

    private static OrderEvent event(String orderId) {

        return OrderEvent.issue(
                OrderId.of(orderId),
                OrderEventType.CREATED,
                Instant.parse("2026-01-01T00:00:00Z")
        );
    }

    @Test
    void islenebilirEventSessizceGecer() {

        assertThatCode(() -> service.process(
                event("order-1"),
                DeliveryAttempt.first()
        )).doesNotThrowAnyException();
    }

    @Test
    void domainHatasiCagiranaYansitilir() {

        assertThatThrownBy(() -> service.process(
                event("always-fail"),
                DeliveryAttempt.first()
        )).isInstanceOf(TemporaryOrderServiceException.class);
    }
}
