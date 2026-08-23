package com.example.kafkalab.adapter.in.messaging;

import com.example.kafkalab.adapter.messaging.OrderEventMessage;
import com.example.kafkalab.adapter.messaging.OrderEventTopics;
import com.example.kafkalab.application.port.in.ProcessOrderEventUseCase;
import com.example.kafkalab.domain.model.DeliveryAttempt;
import com.example.kafkalab.domain.model.OrderEvent;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.springframework.context.annotation.Profile;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;

import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;

/**
 * Ders 7 — blocking retry laboratuvarı.
 *
 * <p>Yalnızca {@code blocking-retry} profilinde aktiftir:
 *
 * <pre>
 * mvn spring-boot:run -Dspring-boot.run.profiles=blocking-retry
 * </pre>
 *
 * <p>Bu listener'da {@code @RetryableTopic} yoktur. Yeniden denemeler
 * {@link com.example.kafkalab.configuration.KafkaErrorConfiguration}
 * içindeki {@code DefaultErrorHandler} tarafından aynı thread üzerinde
 * yapılır; retry süresince partition ilerlemez.
 *
 * <p>{@link OrderEventConsumer} ile aynı portu çağırır; iki laboratuvar
 * arasındaki tek fark hata yönetimidir.
 */
@Component
@Profile("blocking-retry")
@RequiredArgsConstructor
@Slf4j
public class BlockingRetryOrderEventConsumer {

    private final ProcessOrderEventUseCase processOrderEvent;

    /*
     * Blocking retry'de teslim denemesi header'da taşınmaz; retry aynı
     * çağrı zincirinde yapılır. Deneme sayısını görebilmek için yalnızca
     * laboratuvara özel, bellekte tutulan bir sayaç kullanıyoruz.
     *
     * Üretimde bu sayaç doğru değildir: uygulama yeniden başladığında veya
     * partition başka bir consumer'a geçtiğinde sıfırlanır. Gerçek
     * idempotency için kalıcı bir veri deposu gerekir (Ders 9).
     */
    private final ConcurrentHashMap<UUID, DeliveryAttempt> attempts =
            new ConcurrentHashMap<>();

    @KafkaListener(
            topics = OrderEventTopics.MAIN,
            groupId = OrderEventTopics.CONSUMER_GROUP
    )
    public void consume(ConsumerRecord<String, OrderEventMessage> record) {

        OrderEvent event = record.value().toDomain();

        DeliveryAttempt attempt = attempts.merge(
                event.getEventId(),
                DeliveryAttempt.first(),
                (current, ignored) -> current.next()
        );

        log.info(
                """
                        Event işleniyor (blocking retry):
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

        /*
         * Hata fırlarsa sayaç silinmez; bir sonraki blocking retry aynı
         * sayacı görerek artırmaya devam eder.
         */
        processOrderEvent.process(event, attempt);

        attempts.remove(event.getEventId());
    }
}
