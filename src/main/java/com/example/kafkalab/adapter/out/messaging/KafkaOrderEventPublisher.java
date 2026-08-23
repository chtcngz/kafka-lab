package com.example.kafkalab.adapter.out.messaging;

import com.example.kafkalab.adapter.messaging.OrderEventMessage;
import com.example.kafkalab.adapter.messaging.OrderEventTopics;
import com.example.kafkalab.application.port.out.OrderEventPublisherPort;
import com.example.kafkalab.application.port.out.PublishReceipt;
import com.example.kafkalab.domain.model.OrderEvent;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Component;

import java.util.concurrent.CompletableFuture;

/**
 * Outbound adapter — {@link OrderEventPublisherPort}'un Kafka uygulaması.
 *
 * <p>Kafka'ya özgü tek bilgi burada kalır: topic adı, partition anahtarı
 * ve wire formatı. Gönderim asenkrondur; {@code send} broker onayını
 * beklemez, dönen future onay geldiğinde tamamlanır (Ders 3).
 */
@Component
@RequiredArgsConstructor
@Slf4j
public class KafkaOrderEventPublisher implements OrderEventPublisherPort {

    private final KafkaTemplate<String, Object> kafkaTemplate;

    @Override
    public CompletableFuture<PublishReceipt> publish(OrderEvent event) {

        OrderEventMessage message = OrderEventMessage.from(event);

        return kafkaTemplate
                .send(OrderEventTopics.MAIN, event.partitionKey(), message)
                .thenApply(result -> {

                    var metadata = result.getRecordMetadata();

                    return new PublishReceipt(
                            event.getEventId(),
                            metadata.topic(),
                            metadata.partition(),
                            metadata.offset()
                    );
                });
    }
}
