package com.example.kafkalab.domain.model;

import com.example.kafkalab.domain.exception.InvalidOrderEventException;
import org.junit.jupiter.api.Test;

import java.time.Instant;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Ders 9 — idempotency'nin ölçüldüğü iş durumu.
 *
 * <p>Sayaç domain modelinin içindedir; servis ya da veritabanı değil,
 * model artırır.
 */
class CustomerOrderTest {

    private static final Instant OCCURRED_AT =
            Instant.parse("2026-01-01T00:00:00Z");

    private static OrderEvent event(String orderId, OrderEventType type) {

        return OrderEvent.issue(OrderId.of(orderId), type, OCCURRED_AT);
    }

    @Test
    void ilkEventSayaciBirdenBaslatir() {

        CustomerOrder order = CustomerOrder.startWith(
                event("order-1", OrderEventType.CREATED)
        );

        assertThat(order.getOrderId()).isEqualTo(OrderId.of("order-1"));
        assertThat(order.getHandledEventCount()).isEqualTo(1);
        assertThat(order.getLastEventType()).isEqualTo(OrderEventType.CREATED);
        assertThat(order.getLastEventAt()).isEqualTo(OCCURRED_AT);
    }

    @Test
    void herYeniEventSayaciBirArtirir() {

        CustomerOrder order = CustomerOrder
                .startWith(event("order-1", OrderEventType.CREATED))
                .apply(event("order-1", OrderEventType.PAID))
                .apply(event("order-1", OrderEventType.SHIPPED));

        assertThat(order.getHandledEventCount()).isEqualTo(3);
        assertThat(order.getLastEventType()).isEqualTo(OrderEventType.SHIPPED);
    }

    @Test
    void eventUygulamakYeniNesneDondururEskisiDegismez() {

        CustomerOrder ilk = CustomerOrder.startWith(
                event("order-1", OrderEventType.CREATED)
        );

        CustomerOrder ikinci = ilk.apply(event("order-1", OrderEventType.PAID));

        assertThat(ilk.getHandledEventCount()).isEqualTo(1);
        assertThat(ikinci.getHandledEventCount()).isEqualTo(2);
        assertThat(ikinci).isNotSameAs(ilk);
    }

    @Test
    void baskaSiparisinEventiKaliciHataUretir() {

        CustomerOrder order = CustomerOrder.startWith(
                event("order-1", OrderEventType.CREATED)
        );

        assertThatThrownBy(() ->
                order.apply(event("order-2", OrderEventType.PAID)))
                .isInstanceOf(InvalidOrderEventException.class)
                .hasMessageContaining("order-1")
                .hasMessageContaining("order-2");
    }

    @Test
    void gecersizSayacIleGeriYuklenemez() {

        assertThatThrownBy(() -> CustomerOrder.restore(
                OrderId.of("order-1"),
                0,
                OrderEventType.CREATED,
                OCCURRED_AT
        )).isInstanceOf(InvalidOrderEventException.class);
    }

    @Test
    void geriYuklenenSiparisAyniDegereSahiptir() {

        CustomerOrder order = CustomerOrder
                .startWith(event("order-1", OrderEventType.CREATED))
                .apply(event("order-1", OrderEventType.PAID));

        CustomerOrder restored = CustomerOrder.restore(
                OrderId.of("order-1"),
                2,
                OrderEventType.PAID,
                OCCURRED_AT
        );

        assertThat(restored).isEqualTo(order);
    }
}
