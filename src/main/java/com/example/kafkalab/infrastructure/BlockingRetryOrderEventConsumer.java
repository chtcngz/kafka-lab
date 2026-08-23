package com.example.kafkalab.infrastructure;

import com.example.kafkalab.application.OrderProcessingService;
import com.example.kafkalab.event.OrderEvent;
import lombok.RequiredArgsConstructor;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.context.annotation.Profile;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;

import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicInteger;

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
 */
@Component
@Profile("blocking-retry")
@RequiredArgsConstructor
public class BlockingRetryOrderEventConsumer {

    private static final Logger log =
            LoggerFactory.getLogger(BlockingRetryOrderEventConsumer.class);

    private final OrderProcessingService orderProcessingService;

    /*
     * Blocking retry'de teslim denemesi header'da taşınmaz; retry aynı
     * çağrı zincirinde yapılır. Deneme sayısını görebilmek için yalnızca
     * laboratuvara özel, bellekte tutulan bir sayaç kullanıyoruz.
     *
     * Üretimde bu sayaç doğru değildir: uygulama yeniden başladığında veya
     * partition başka bir consumer'a geçtiğinde sıfırlanır. Gerçek
     * idempotency için kalıcı bir veri deposu gerekir (Ders 9).
     */
    private final ConcurrentHashMap<String, AtomicInteger> attempts =
            new ConcurrentHashMap<>();

    @KafkaListener(
            topics = "order-events",
            groupId = "order-service"
    )
    public void consume(ConsumerRecord<String, OrderEvent> record) {

        OrderEvent event = record.value();
        String eventKey = event.eventId().toString();

        int attempt = attempts
                .computeIfAbsent(eventKey, ignored -> new AtomicInteger())
                .incrementAndGet();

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
                event.eventId(),
                event.orderId(),
                event.eventType(),
                attempt
        );

        /*
         * Hata fırlarsa sayaç silinmez; bir sonraki blocking retry aynı
         * sayacı görerek artırmaya devam eder.
         */
        orderProcessingService.process(event, attempt);

        attempts.remove(eventKey);
    }
}
