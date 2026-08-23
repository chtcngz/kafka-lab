package com.example.kafkalab.infrastructure;

import com.example.kafkalab.application.OrderProcessingService;
import com.example.kafkalab.event.OrderEvent;
import com.example.kafkalab.exception.TemporaryOrderServiceException;
import lombok.RequiredArgsConstructor;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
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
public class OrderEventConsumer {

    private static final Logger log =
            LoggerFactory.getLogger(OrderEventConsumer.class);

    private final OrderProcessingService orderProcessingService;

    /*
     * attempts = 4 -> ilk deneme + 3 retry.
     * Exponential backoff 2s, 4s, 8s olduğu için üç ayrı retry topic oluşur.
     *
     * include listesinde yalnızca geçici hata var; InvalidOrderEventException
     * retry topic'lerine uğramadan doğrudan DLT'ye gider.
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
            numPartitions = "3",
            replicationFactor = "1"
    )
    @KafkaListener(
            topics = "order-events",
            groupId = "order-service"
    )
    public void consume(
            ConsumerRecord<String, OrderEvent> record,
            KafkaMessageHeaderAccessor accessor) {

        OrderEvent event = record.value();

        /*
         * Deneme sayacı header'lardan okunur; blocking retry'den farklı
         * olarak uygulama içinde tutulan bir sayaca gerek yoktur.
         */
        int attempt = accessor.getNonBlockingRetryDeliveryAttempt();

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
                event.eventId(),
                event.orderId(),
                event.eventType(),
                attempt
        );

        orderProcessingService.process(event, attempt);
    }

    @DltHandler
    public void processDlt(
            ConsumerRecord<String, OrderEvent> record) {

        OrderEvent event = record.value();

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
                event
        );
    }
}
