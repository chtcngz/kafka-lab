package com.example.kafkalab.configuration;

import com.example.kafkalab.adapter.messaging.OrderEventTopics;
import com.example.kafkalab.domain.model.ConsumerName;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

/**
 * Ders 9 — inbox kimliğinin bağlanması.
 *
 * <p>Inbox kaydı "bu event bu tüketici tarafından işlendi" der. Bu
 * laboratuvarda tüketici, Kafka consumer group'u ile aynı adı taşır —
 * ama bunu bilen yer burasıdır. Uygulama katmanı yalnızca bir
 * {@link ConsumerName} görür; Kafka'nın group adını değil.
 *
 * <p>Ad değişirse eski inbox damgaları artık eşleşmez ve olaylar bir kez
 * daha işlenir. Bu yüzden {@code order-service} adı, consumer group adı
 * gibi, sözleşmenin parçasıdır.
 */
@Configuration(proxyBeanMethods = false)
public class EventProcessingConfiguration {

    @Bean
    ConsumerName inboxConsumerName() {

        return ConsumerName.of(OrderEventTopics.CONSUMER_GROUP);
    }
}
