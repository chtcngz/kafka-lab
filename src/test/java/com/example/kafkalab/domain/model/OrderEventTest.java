package com.example.kafkalab.domain.model;

import com.example.kafkalab.domain.exception.InvalidOrderEventException;
import com.example.kafkalab.domain.exception.TemporaryOrderServiceException;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;

import java.time.Instant;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatCode;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Domain modelinin kendi kurallarını koruduğunu doğrular.
 *
 * <p>Bu testler Spring context'i başlatmaz; rich domain'in en somut
 * kazancı budur — iş kuralı framework olmadan test edilebilir.
 */
class OrderEventTest {

    private static OrderEvent event(String orderId, OrderEventType type) {

        return OrderEvent.issue(
                OrderId.of(orderId),
                type,
                Instant.parse("2026-01-01T00:00:00Z")
        );
    }

    @Nested
    class Uretim {

        @Test
        void yeniEventGuncelSemaSurumuyleUretilir() {

            OrderEvent event = event("order-1", OrderEventType.CREATED);

            assertThat(event.getSchemaVersion())
                    .isEqualTo(OrderEvent.CURRENT_SCHEMA_VERSION);

            assertThat(event.getEventId()).isNotNull();
            assertThat(event.partitionKey()).isEqualTo("order-1");
        }

        @Test
        void bosOrderIdKaliciHataUretir() {

            assertThatThrownBy(() -> OrderId.of("  "))
                    .isInstanceOf(InvalidOrderEventException.class);
        }

        @Test
        void gecersizSemaSurumuKaliciHataUretir() {

            assertThatThrownBy(() -> OrderEvent.restore(
                    UUID.randomUUID(),
                    0,
                    OrderEventType.CREATED,
                    OrderId.of("order-1"),
                    Instant.now()
            )).isInstanceOf(InvalidOrderEventException.class);
        }

        @Test
        void eksikAlanKaliciHataUretir() {

            assertThatThrownBy(() -> OrderEvent.restore(
                    null,
                    1,
                    OrderEventType.CREATED,
                    OrderId.of("order-1"),
                    Instant.now()
            )).isInstanceOf(InvalidOrderEventException.class);
        }
    }

    @Nested
    class Senaryolar {

        @Test
        void varsayilanSiparisIlkDenemedeBasariliOlur() {

            assertThatCode(() -> event("order-1", OrderEventType.CREATED)
                    .ensureProcessable(DeliveryAttempt.first()))
                    .doesNotThrowAnyException();
        }

        @Test
        void invalidSiparisiHerDenemedeKaliciHataUretir() {

            OrderEvent event = event("invalid", OrderEventType.CREATED);

            assertThatThrownBy(() ->
                    event.ensureProcessable(DeliveryAttempt.of(9)))
                    .isInstanceOf(InvalidOrderEventException.class);
        }

        @Test
        void alwaysFailSiparisiHerDenemedeGeciciHataUretir() {

            OrderEvent event = event("always-fail", OrderEventType.CREATED);

            assertThatThrownBy(() ->
                    event.ensureProcessable(DeliveryAttempt.of(4)))
                    .isInstanceOf(TemporaryOrderServiceException.class);
        }

        @Test
        void retrySiparisiUcuncuDenemedeBasariliOlur() {

            OrderEvent event = event("retry", OrderEventType.CREATED);

            assertThatThrownBy(() ->
                    event.ensureProcessable(DeliveryAttempt.of(1)))
                    .isInstanceOf(TemporaryOrderServiceException.class);

            assertThatThrownBy(() ->
                    event.ensureProcessable(DeliveryAttempt.of(2)))
                    .isInstanceOf(TemporaryOrderServiceException.class);

            assertThatCode(() ->
                    event.ensureProcessable(DeliveryAttempt.of(3)))
                    .doesNotThrowAnyException();
        }

        @Test
        void orderingDemoYalnizcaCreatedEventiniGeciktirir() {

            assertThatThrownBy(() ->
                    event("ordering-demo", OrderEventType.CREATED)
                            .ensureProcessable(DeliveryAttempt.first()))
                    .isInstanceOf(TemporaryOrderServiceException.class);

            assertThatCode(() ->
                    event("ordering-demo", OrderEventType.PAID)
                            .ensureProcessable(DeliveryAttempt.first()))
                    .doesNotThrowAnyException();
        }

        @Test
        void senaryoCozumuBuyukKucukHarfDuyarsizdir() {

            assertThatThrownBy(() ->
                    event("INVALID", OrderEventType.CREATED)
                            .ensureProcessable(DeliveryAttempt.first()))
                    .isInstanceOf(InvalidOrderEventException.class);
        }
    }
}
