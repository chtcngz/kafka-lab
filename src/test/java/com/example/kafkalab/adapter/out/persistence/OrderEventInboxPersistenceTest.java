package com.example.kafkalab.adapter.out.persistence;

import com.example.kafkalab.application.port.in.ProcessOrderEventUseCase;
import com.example.kafkalab.application.port.out.DeliveryLogPort;
import com.example.kafkalab.application.port.out.ProcessedEventPort;
import com.example.kafkalab.domain.exception.TemporaryOrderServiceException;
import com.example.kafkalab.domain.model.ConsumerName;
import com.example.kafkalab.domain.model.DeliveryAttempt;
import com.example.kafkalab.domain.model.OrderEvent;
import com.example.kafkalab.domain.model.OrderEventType;
import com.example.kafkalab.domain.model.OrderId;
import com.example.kafkalab.support.PostgresTestContainerConfiguration;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.context.annotation.Import;
import org.springframework.dao.DataIntegrityViolationException;
import org.springframework.test.context.ActiveProfiles;

import java.time.Instant;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Ders 9 — inbox pattern'in gerçek PostgreSQL üzerindeki davranışı.
 *
 * <p>Sahte depolarla doğrulanamayan üç şey burada doğrulanır:
 * transaction'ın gerçekten geri alınması, birincil anahtar kısıtının
 * duplicate damgayı reddetmesi ve teslim sayacının iş transaction'ından
 * bağımsız commit edilmesi.
 *
 * <p>Çalışan bir Docker gerekir; broker gerekmez.
 */
@SpringBootTest
@ActiveProfiles("test")
@Import(PostgresTestContainerConfiguration.class)
class OrderEventInboxPersistenceTest {

    @Autowired
    private ProcessOrderEventUseCase processOrderEvent;

    @Autowired
    private ProcessedEventPort processedEvents;

    @Autowired
    private DeliveryLogPort deliveryLog;

    @Autowired
    private ConsumerName consumerName;

    @Autowired
    private CustomerOrderJpaRepository customerOrders;

    @Autowired
    private ProcessedEventJpaRepository processedEventRows;

    @Autowired
    private EventDeliveryJpaRepository deliveryRows;

    private static OrderEvent event(String orderId) {

        return OrderEvent.issue(
                OrderId.of(orderId),
                OrderEventType.CREATED,
                Instant.parse("2026-01-01T00:00:00Z")
        );
    }

    private int handledEventCount(String orderId) {

        return customerOrders.findById(orderId)
                .map(CustomerOrderEntity::getHandledEventCount)
                .orElse(0);
    }

    @BeforeEach
    void tablolariTemizle() {

        customerOrders.deleteAll();
        processedEventRows.deleteAll();
        deliveryRows.deleteAll();
    }

    @Test
    void ayniEventIkiKezTeslimEdilseDeIsBirKezYapilir() {

        OrderEvent event = event("order-1");

        processOrderEvent.process(event, DeliveryAttempt.first());
        processOrderEvent.process(event, DeliveryAttempt.of(2));

        assertThat(handledEventCount("order-1")).isEqualTo(1);
        assertThat(processedEventRows.count()).isEqualTo(1);
    }

    @Test
    void farkliEventlerAyniSiparisinSayaciniArtirir() {

        processOrderEvent.process(event("order-1"), DeliveryAttempt.first());
        processOrderEvent.process(event("order-1"), DeliveryAttempt.first());

        assertThat(handledEventCount("order-1")).isEqualTo(2);
        assertThat(processedEventRows.count()).isEqualTo(2);
    }

    @Test
    void basarisizIslemdeSiparisVeInboxBirlikteGeriAlinir() {

        OrderEvent event = event("always-fail");

        assertThatThrownBy(() ->
                processOrderEvent.process(event, DeliveryAttempt.first()))
                .isInstanceOf(TemporaryOrderServiceException.class);

        assertThat(handledEventCount("always-fail")).isZero();
        assertThat(processedEventRows.count()).isZero();
    }

    @Test
    void teslimSayaciIsTransactionGeriAlinsaDaArtar() {

        OrderEvent event = event("always-fail");

        for (int i = 0; i < 2; i++) {
            assertThatThrownBy(() -> processOrderEvent.process(event))
                    .isInstanceOf(TemporaryOrderServiceException.class);
        }

        assertThat(deliveryLog.findAttempt(event.getEventId(), consumerName))
                .contains(DeliveryAttempt.of(2));

        assertThat(handledEventCount("always-fail")).isZero();
    }

    @Test
    void kaliciSayacUcuncuTeslimattaSenaryoyuBasariyaCevirir() {

        OrderEvent event = event("retry");

        for (int i = 0; i < 2; i++) {
            assertThatThrownBy(() -> processOrderEvent.process(event))
                    .isInstanceOf(TemporaryOrderServiceException.class);
        }

        processOrderEvent.process(event);

        assertThat(handledEventCount("retry")).isEqualTo(1);
        assertThat(deliveryLog.findAttempt(event.getEventId(), consumerName))
                .contains(DeliveryAttempt.of(3));
    }

    @Test
    void ayniDamgaIkinciKezYazilamaz() {

        UUID eventId = UUID.randomUUID();

        processedEvents.markProcessed(eventId, consumerName, Instant.now());

        /*
         * Kısıt olmasaydı ikinci yazma mevcut satırı sessizce günceller
         * ve yarışan iki teslimat çift yan etki üretirdi.
         */
        assertThatThrownBy(() ->
                processedEvents.markProcessed(
                        eventId, consumerName, Instant.now()))
                .isInstanceOf(DataIntegrityViolationException.class);
    }

    @Test
    void damgaFarkliTuketiciIcinAyriTutulur() {

        UUID eventId = UUID.randomUUID();

        ConsumerName digerTuketici = ConsumerName.of("reporting-service");

        processedEvents.markProcessed(eventId, consumerName, Instant.now());

        assertThat(processedEvents.isProcessed(eventId, consumerName)).isTrue();
        assertThat(processedEvents.isProcessed(eventId, digerTuketici))
                .isFalse();
    }
}
