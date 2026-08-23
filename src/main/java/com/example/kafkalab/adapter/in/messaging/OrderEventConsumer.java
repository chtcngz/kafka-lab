package com.example.kafkalab.adapter.in.messaging;

import com.example.kafkalab.adapter.messaging.OrderEventMessage;
import com.example.kafkalab.adapter.messaging.OrderEventTopics;
import com.example.kafkalab.application.port.in.ProcessOrderEventUseCase;
import com.example.kafkalab.domain.exception.TemporaryOrderServiceException;
import com.example.kafkalab.domain.model.DeliveryAttempt;
import com.example.kafkalab.domain.model.OrderEvent;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.springframework.context.annotation.Profile;
import org.springframework.kafka.annotation.BackOff;
import org.springframework.kafka.annotation.DltHandler;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.annotation.RetryableTopic;
import org.springframework.kafka.support.KafkaMessageHeaderAccessor;
import org.springframework.stereotype.Component;

/**
 * Ders 8 — non-blocking retry (varsayılan laboratuvar).
 *
 * <p>Inbound adapter: Kafka'dan okur, mesajı domain modeline çevirir ve
 * {@link ProcessOrderEventUseCase} portunu çağırır. Kararı port arkasındaki
 * domain verir; bu sınıfta iş kuralı yoktur.
 *
 * <p>Başarısız event, aynı partition'ı bekletmek yerine gecikme değeriyle
 * adlandırılmış retry topic'lerine taşınır:
 *
 * <pre>
 * order-events
 * order-events-retry-2000
 * order-events-retry-4000
 * order-events-retry-8000
 * order-events-dlt
 * </pre>
 *
 * <p>Ders 7'nin blocking retry sürümü için {@code blocking-retry} profilini
 * kullanın: {@link BlockingRetryOrderEventConsumer}.
 */
@Component
@Profile("!blocking-retry")
@RequiredArgsConstructor
@Slf4j
public class OrderEventConsumer {

    private final ProcessOrderEventUseCase processOrderEvent;

    /*
     * attempts = 4 -> ilk deneme + 3 retry.
     * Exponential backoff 2s, 4s, 8s olduğu için üç ayrı retry topic oluşur.
     *
     * include listesinde yalnızca geçici hata var; InvalidOrderEventException
     * retry topic'lerine uğramadan doğrudan DLT'ye gider. Mesajı domain
     * modeline çeviremediğimiz durumlar da (bozuk sözleşme) aynı yoldan
     * DLT'ye düşer.
     */
    @RetryableTopic(
            attempts = "4",
            backOff = @BackOff(
                    delay = 2000,
                    multiplier = 2.0,
                    maxDelay = 8000
            ),
            include = TemporaryOrderServiceException.class,
            kafkaTemplate = "kafkaTemplate",
            autoCreateTopics = "true",
            numPartitions = OrderEventTopics.PARTITIONS,
            replicationFactor = OrderEventTopics.REPLICATION_FACTOR
    )
    @KafkaListener(
            topics = OrderEventTopics.MAIN,
            groupId = OrderEventTopics.CONSUMER_GROUP
    )
    public void consume(
            ConsumerRecord<String, OrderEventMessage> record,
            KafkaMessageHeaderAccessor accessor) {

        OrderEvent event = record.value().toDomain();

        /*
         * Deneme sayacı header'lardan okunur; blocking retry'den farklı
         * olarak uygulama içinde tutulan bir sayaca gerek yoktur.
         */
        DeliveryAttempt attempt = DeliveryAttempt.of(
                accessor.getNonBlockingRetryDeliveryAttempt()
        );

        log.info(
                """
                        Event işleniyor:
                          topic={}
                          partition={}
                          offset={}
                          key={}
                          eventId={}
                          orderId={}
                          eventType={}
                          attempt={}
                        """,
                record.topic(),
                record.partition(),
                record.offset(),
                record.key(),
                event.getEventId(),
                event.getOrderId(),
                event.getEventType(),
                attempt
        );

        processOrderEvent.process(event, attempt);
    }

    @DltHandler
    public void processDlt(ConsumerRecord<String, OrderEventMessage> record) {

        log.error(
                """
                        Event DLT'ye ulaştı:
                          topic={}
                          partition={}
                          offset={}
                          key={}
                          event={}
                        """,
                record.topic(),
                record.partition(),
                record.offset(),
                record.key(),
                record.value()
        );
    }
}
