package com.example.kafkalab.application.port.out;

import com.example.kafkalab.domain.model.OrderEvent;

import java.util.concurrent.CompletableFuture;

/**
 * Outbound port — eventi dış dünyaya yayınlar.
 *
 * <p>Uygulama katmanı bu arayüzü görür, Kafka'yı görmez. Gerçek
 * gönderimi {@code adapter.out.messaging.KafkaOrderEventPublisher} yapar;
 * testlerde yerine sahte bir implementasyon konabilir.
 */
public interface OrderEventPublisherPort {

    /**
     * @return broker onayı geldiğinde tamamlanan makbuz; gönderim
     * başarısızsa future istisna ile tamamlanır
     */
    CompletableFuture<PublishReceipt> publish(OrderEvent event);
}
