package com.example.kafkalab.adapter.in.messaging;

import com.example.kafkalab.adapter.messaging.OrderEventMessage;
import com.example.kafkalab.adapter.messaging.OrderEventTopics;
import com.example.kafkalab.application.port.in.ProcessOrderEventUseCase;
import com.example.kafkalab.domain.model.OrderEvent;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.springframework.context.annotation.Profile;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;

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
 * <p>Blocking retry'de teslim denemesi hiçbir header'da taşınmaz. Ders
 * 9'a kadar deneme sayısı bu sınıfın içinde, bellekte tutulan bir
 * {@code ConcurrentHashMap} ile sayılıyordu; uygulama yeniden
 * başladığında ya da partition başka bir consumer'a geçtiğinde sayaç
 * sıfırlanıyordu. Sayaç artık kalıcı depodadır ve uygulama katmanı
 * tarafından çözülür — listener yalnızca eventi teslim eder.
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

    @KafkaListener(
            topics = OrderEventTopics.MAIN,
            groupId = OrderEventTopics.CONSUMER_GROUP
    )
    public void consume(ConsumerRecord<String, OrderEventMessage> record) {

        OrderEvent event = record.value().toDomain();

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
                        """,
                record.topic(),
                record.partition(),
                record.offset(),
                record.key(),
                event.getEventId(),
                event.getOrderId(),
                event.getEventType()
        );

        processOrderEvent.process(event);
    }
}
