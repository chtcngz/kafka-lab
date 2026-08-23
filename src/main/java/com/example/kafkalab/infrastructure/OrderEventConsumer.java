package com.example.kafkalab.infrastructure;

import com.example.kafkalab.event.OrderEvent;
import com.example.kafkalab.exception.InvalidOrderEventException;
import com.example.kafkalab.exception.TemporaryOrderServiceException;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.annotation.BackOff;
import org.springframework.kafka.annotation.DltHandler;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.annotation.RetryableTopic;
import org.springframework.kafka.support.KafkaMessageHeaderAccessor;
import org.springframework.stereotype.Component;

@Component
public class OrderEventConsumer {

    private static final Logger log = LoggerFactory.getLogger(OrderEventConsumer.class);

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

        int attempt =
                accessor.getNonBlockingRetryDeliveryAttempt();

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

        simulateFailure(event, attempt);

        log.info(
                "Event başarıyla işlendi. eventId={}, attempt={}",
                event.eventId(),
                attempt
        );
    }

    private void simulateFailure(
            OrderEvent event,
            int attempt) {

        /*
         * Kalıcı hata: include listesinde bulunmadığı için
         * retry yapılmadan DLT'ye gider.
         */
        if ("invalid".equalsIgnoreCase(event.orderId())) {
            throw new InvalidOrderEventException(
                    "Geçersiz orderId: " + event.orderId()
            );
        }

        /*
         * Her denemede başarısız olur ve sonunda DLT'ye gider.
         */
        if ("always-fail".equalsIgnoreCase(event.orderId())) {
            throw new TemporaryOrderServiceException(
                    "Servis hâlâ kullanılamıyor"
            );
        }

        /*
         * İlk iki teslimatta başarısız, üçüncüde başarılı.
         */
        if ("retry".equalsIgnoreCase(event.orderId())
                && attempt < 3) {

            throw new TemporaryOrderServiceException(
                    "Geçici servis hatası"
            );
        }

        /*
         * Ordering deneyi:
         * CREATED gecikirken PAID ana topic'te ilerleyecek.
         */
        if ("ordering-demo".equalsIgnoreCase(event.orderId())
                && event.eventType() == OrderEventType.CREATED
                && attempt < 3) {

            throw new TemporaryOrderServiceException(
                    "CREATED eventi geçici olarak işlenemedi"
            );
        }
    }

    @DltHandler
    public void processDlt(OrderEvent event) {

        log.error(
                """
                        Event DLT'ye ulaştı:
                          eventId={}
                          orderId={}
                          eventType={}
                        """,
                event.eventId(),
                event.orderId(),
                event.eventType()
        );
    }
}