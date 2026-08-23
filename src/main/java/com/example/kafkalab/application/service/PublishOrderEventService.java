package com.example.kafkalab.application.service;

import com.example.kafkalab.application.port.in.PublishOrderEventCommand;
import com.example.kafkalab.application.port.in.PublishOrderEventUseCase;
import com.example.kafkalab.application.port.out.OrderEventPublishFailedException;
import com.example.kafkalab.application.port.out.OrderEventPublisherPort;
import com.example.kafkalab.application.port.out.PublishReceipt;
import com.example.kafkalab.domain.model.OrderEvent;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.stereotype.Service;

import java.time.Instant;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;

/**
 * {@link PublishOrderEventUseCase} uygulaması.
 *
 * <p>Eventi domain fabrikasıyla üretir ve outbound porta verir. Gönderim
 * hatasını, hangi eventin kaybedildiğini taşıyan tek bir istisna tipine
 * çevirir; böylece web adapter'ının Kafka istisnalarını tanımasına gerek
 * kalmaz.
 */
@Service
@RequiredArgsConstructor
@Slf4j
public class PublishOrderEventService implements PublishOrderEventUseCase {

    private final OrderEventPublisherPort orderEventPublisher;

    @Override
    public CompletableFuture<PublishReceipt> publish(
            PublishOrderEventCommand command) {

        OrderEvent event = OrderEvent.issue(
                command.orderId(),
                command.eventType(),
                Instant.now()
        );

        return orderEventPublisher.publish(event)
                .exceptionally(error -> {

                    Throwable cause = unwrap(error);

                    log.error(
                            "Event gönderilemedi. eventId={}, orderId={}",
                            event.getEventId(),
                            event.getOrderId(),
                            cause
                    );

                    throw new OrderEventPublishFailedException(
                            event.getEventId(),
                            cause
                    );
                });
    }

    private static Throwable unwrap(Throwable error) {

        if (error instanceof CompletionException
                && error.getCause() != null) {

            return error.getCause();
        }

        return error;
    }
}
