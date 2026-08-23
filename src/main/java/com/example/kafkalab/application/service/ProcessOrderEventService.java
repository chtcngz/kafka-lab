package com.example.kafkalab.application.service;

import com.example.kafkalab.application.port.in.ProcessOrderEventUseCase;
import com.example.kafkalab.application.port.out.CustomerOrderRepositoryPort;
import com.example.kafkalab.application.port.out.DeliveryLogPort;
import com.example.kafkalab.application.port.out.ProcessedEventPort;
import com.example.kafkalab.domain.model.ConsumerName;
import com.example.kafkalab.domain.model.CustomerOrder;
import com.example.kafkalab.domain.model.DeliveryAttempt;
import com.example.kafkalab.domain.model.OrderEvent;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import java.time.Instant;

/**
 * {@link ProcessOrderEventUseCase} uygulaması — idempotent consumer
 * (Ders 9).
 *
 * <p>Kafka <b>en az bir kez</b> teslim eder: rebalance, offset commit
 * öncesi çökme ya da DLT replay aynı eventi ikinci kez getirebilir. Bu
 * yüzden yan etkiyi tekrarlamamak consumer'ın sorumluluğudur.
 *
 * <p>Akış üç adımdır ve ilk ikisi <b>tek bir transaction</b> içindedir:
 *
 * <ol>
 *   <li>Inbox'ta damga var mı? Varsa hiçbir şey yapılmaz.</li>
 *   <li>İş güncellemesi yapılır ({@link CustomerOrder}).</li>
 *   <li>Damga basılır.</li>
 * </ol>
 *
 * <p>İş güncellemesi ile damganın aynı transaction'da olması şarttır:
 * ikisi ayrı commit edilseydi arada kalan çökme ya çift yan etkiye
 * (damga yazılmadı) ya da kaybolan işe (damga yazıldı, iş yazılmadı)
 * yol açardı.
 *
 * <p>Hangi eventin hangi denemede başarısız olacağına yine domain modeli
 * karar verir ({@link OrderEvent#ensureProcessable}); servis kuralı
 * kopyalamaz.
 */
@Service
@RequiredArgsConstructor
@Slf4j
public class ProcessOrderEventService implements ProcessOrderEventUseCase {

    private final ProcessedEventPort processedEvents;
    private final DeliveryLogPort deliveryLog;
    private final CustomerOrderRepositoryPort customerOrders;

    /**
     * Bu uygulamanın inbox kimliği; {@code configuration} katmanında
     * Kafka consumer group adına bağlanır.
     */
    private final ConsumerName consumerName;

    @Override
    @Transactional
    public void process(OrderEvent event, DeliveryAttempt attempt) {

        if (processedEvents.isProcessed(event.getEventId(), consumerName)) {

            log.info(
                    "Duplicate event atlandı. eventId={}, orderId={}, "
                            + "attempt={}, consumer={}",
                    event.getEventId(),
                    event.getOrderId(),
                    attempt,
                    consumerName
            );

            return;
        }

        /*
         * Hata buradan fırlarsa transaction geri alınır: ne iş
         * güncellemesi ne de inbox damgası kalır. Event yeniden
         * denenmeye uygun durumda bırakılır.
         */
        event.ensureProcessable(attempt);

        CustomerOrder order = customerOrders.findById(event.getOrderId())
                .map(existing -> existing.apply(event))
                .orElseGet(() -> CustomerOrder.startWith(event));

        customerOrders.save(order);

        processedEvents.markProcessed(
                event.getEventId(),
                consumerName,
                Instant.now()
        );

        log.info(
                "Event başarıyla işlendi. eventId={}, orderId={}, "
                        + "attempt={}, handledEventCount={}",
                event.getEventId(),
                event.getOrderId(),
                attempt,
                order.getHandledEventCount()
        );
    }

    /**
     * {@inheritDoc}
     *
     * <p>Teslim sayacı iş transaction'ından bağımsız commit edilir; bu
     * yüzden {@link DeliveryLogPort} uygulaması kendi transaction'ını
     * açar. Sayaç, iş güncellemesi geri alınsa bile artmış kalmalıdır —
     * yoksa "üçüncü denemede başarılı ol" senaryosu hiçbir zaman
     * üçüncü denemeye ulaşamaz.
     */
    @Override
    @Transactional
    public void process(OrderEvent event) {

        DeliveryAttempt attempt = deliveryLog.recordDelivery(
                event.getEventId(),
                consumerName,
                Instant.now()
        );

        process(event, attempt);
    }
}
