package com.example.kafkalab.application.service;

import com.example.kafkalab.application.port.out.CustomerOrderRepositoryPort;
import com.example.kafkalab.application.port.out.DeliveryLogPort;
import com.example.kafkalab.application.port.out.ProcessedEventPort;
import com.example.kafkalab.domain.exception.TemporaryOrderServiceException;
import com.example.kafkalab.domain.model.ConsumerName;
import com.example.kafkalab.domain.model.CustomerOrder;
import com.example.kafkalab.domain.model.DeliveryAttempt;
import com.example.kafkalab.domain.model.OrderEvent;
import com.example.kafkalab.domain.model.OrderEventType;
import com.example.kafkalab.domain.model.OrderId;
import org.junit.jupiter.api.Test;

import java.time.Instant;
import java.util.HashMap;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatCode;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Ders 9 — idempotent consumer'ın kuralları, veritabanı olmadan.
 *
 * <p>Outbound portların yerine bellekte sahte implementasyonlar konur;
 * test ne broker ne PostgreSQL ister. Transaction davranışı burada
 * doğrulanamaz (sahte depoların rollback'i yoktur); onu gerçek
 * PostgreSQL'e karşı koşan {@code OrderEventInboxPersistenceTest}
 * doğrular.
 */
class ProcessOrderEventServiceTest {

    private static final ConsumerName CONSUMER =
            ConsumerName.of("order-service");

    private static final Instant OCCURRED_AT =
            Instant.parse("2026-01-01T00:00:00Z");

    private final FakeProcessedEvents processedEvents =
            new FakeProcessedEvents();

    private final FakeDeliveryLog deliveryLog = new FakeDeliveryLog();

    private final FakeCustomerOrders customerOrders = new FakeCustomerOrders();

    private final ProcessOrderEventService service =
            new ProcessOrderEventService(
                    processedEvents,
                    deliveryLog,
                    customerOrders,
                    CONSUMER
            );

    private static OrderEvent event(String orderId) {

        return OrderEvent.issue(
                OrderId.of(orderId),
                OrderEventType.CREATED,
                OCCURRED_AT
        );
    }

    private int handledEventCount(String orderId) {

        return customerOrders.findById(OrderId.of(orderId))
                .map(CustomerOrder::getHandledEventCount)
                .orElse(0);
    }

    @Test
    void ilkTeslimatSiparisiOlusturupInboxaDamgaBasar() {

        OrderEvent event = event("order-1");

        service.process(event, DeliveryAttempt.first());

        assertThat(handledEventCount("order-1")).isEqualTo(1);
        assertThat(processedEvents.isProcessed(event.getEventId(), CONSUMER))
                .isTrue();
    }

    @Test
    void ayniEventIkinciKezYanEtkiUretmez() {

        OrderEvent event = event("order-1");

        service.process(event, DeliveryAttempt.first());
        service.process(event, DeliveryAttempt.of(2));

        assertThat(handledEventCount("order-1")).isEqualTo(1);
    }

    @Test
    void ayniSiparisinFarkliEventleriSayaciArtirir() {

        service.process(event("order-1"), DeliveryAttempt.first());
        service.process(event("order-1"), DeliveryAttempt.first());

        assertThat(handledEventCount("order-1")).isEqualTo(2);
    }

    @Test
    void basarisizEventInboxaYazilmaz() {

        OrderEvent event = event("always-fail");

        assertThatThrownBy(() ->
                service.process(event, DeliveryAttempt.first()))
                .isInstanceOf(TemporaryOrderServiceException.class);

        assertThat(processedEvents.isProcessed(event.getEventId(), CONSUMER))
                .isFalse();

        assertThat(handledEventCount("always-fail")).isZero();
    }

    @Test
    void damgalanmisEventTekrarGeldigindeSenaryoCalistirilmaz() {

        OrderEvent event = event("always-fail");

        processedEvents.markProcessed(
                event.getEventId(),
                CONSUMER,
                Instant.now()
        );

        assertThatCode(() ->
                service.process(event, DeliveryAttempt.first()))
                .doesNotThrowAnyException();
    }

    @Test
    void teslimSayaciTasinmiyorsaKaliciDepodanCozulur() {

        OrderEvent event = event("retry");

        // İlk iki teslimat geçici hata üretir; sayaç kalıcı olduğu için
        // üçüncü teslimatta senaryo başarıya döner.
        assertThatThrownBy(() -> service.process(event))
                .isInstanceOf(TemporaryOrderServiceException.class);

        assertThatThrownBy(() -> service.process(event))
                .isInstanceOf(TemporaryOrderServiceException.class);

        assertThatCode(() -> service.process(event))
                .doesNotThrowAnyException();

        assertThat(handledEventCount("retry")).isEqualTo(1);

        assertThat(deliveryLog.findAttempt(event.getEventId(), CONSUMER))
                .contains(DeliveryAttempt.of(3));
    }

    /**
     * Inbox'ın bellekteki karşılığı.
     */
    private static final class FakeProcessedEvents
            implements ProcessedEventPort {

        private final Map<String, Instant> stamps = new HashMap<>();

        private static String key(UUID eventId, ConsumerName consumer) {
            return eventId + "@" + consumer;
        }

        @Override
        public boolean isProcessed(UUID eventId, ConsumerName consumer) {
            return stamps.containsKey(key(eventId, consumer));
        }

        @Override
        public void markProcessed(
                UUID eventId,
                ConsumerName consumer,
                Instant processedAt) {

            stamps.put(key(eventId, consumer), processedAt);
        }
    }

    /**
     * Teslim sayacının bellekteki karşılığı.
     */
    private static final class FakeDeliveryLog implements DeliveryLogPort {

        private final Map<String, Integer> attempts = new HashMap<>();

        private static String key(UUID eventId, ConsumerName consumer) {
            return eventId + "@" + consumer;
        }

        @Override
        public DeliveryAttempt recordDelivery(
                UUID eventId,
                ConsumerName consumer,
                Instant seenAt) {

            return DeliveryAttempt.of(attempts.merge(
                    key(eventId, consumer), 1, Integer::sum
            ));
        }

        @Override
        public Optional<DeliveryAttempt> findAttempt(
                UUID eventId,
                ConsumerName consumer) {

            return Optional
                    .ofNullable(attempts.get(key(eventId, consumer)))
                    .map(DeliveryAttempt::of);
        }
    }

    /**
     * Sipariş deposunun bellekteki karşılığı.
     */
    private static final class FakeCustomerOrders
            implements CustomerOrderRepositoryPort {

        private final Map<OrderId, CustomerOrder> orders = new HashMap<>();

        @Override
        public Optional<CustomerOrder> findById(OrderId orderId) {
            return Optional.ofNullable(orders.get(orderId));
        }

        @Override
        public void save(CustomerOrder order) {
            orders.put(order.getOrderId(), order);
        }
    }
}
