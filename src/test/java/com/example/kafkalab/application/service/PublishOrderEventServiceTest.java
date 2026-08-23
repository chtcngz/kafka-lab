package com.example.kafkalab.application.service;

import com.example.kafkalab.application.port.in.PublishOrderEventCommand;
import com.example.kafkalab.application.port.out.OrderEventPublishFailedException;
import com.example.kafkalab.application.port.out.OrderEventPublisherPort;
import com.example.kafkalab.application.port.out.PublishReceipt;
import com.example.kafkalab.domain.model.OrderEvent;
import com.example.kafkalab.domain.model.OrderEventType;
import com.example.kafkalab.domain.model.OrderId;
import org.junit.jupiter.api.Test;

import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Use case'in broker olmadan test edilebildiğini gösterir: outbound port
 * yerine bellekte bir sahte implementasyon konur.
 */
class PublishOrderEventServiceTest {

    private static final PublishOrderEventCommand COMMAND =
            PublishOrderEventCommand.issue(
                    OrderId.of("order-1"),
                    OrderEventType.CREATED
            );

    /**
     * Gönderilen eventi kaydeden, başarıyı taklit eden sahte port.
     */
    private static final class RecordingPublisher
            implements OrderEventPublisherPort {

        private OrderEvent published;

        @Override
        public CompletableFuture<PublishReceipt> publish(OrderEvent event) {

            this.published = event;

            return CompletableFuture.completedFuture(new PublishReceipt(
                    event.getEventId(),
                    "order-events",
                    1,
                    42L
            ));
        }
    }

    @Test
    void eventUretilirVePortaVerilir() {

        RecordingPublisher publisher = new RecordingPublisher();

        PublishReceipt receipt =
                new PublishOrderEventService(publisher)
                        .publish(COMMAND)
                        .join();

        assertThat(publisher.published.getOrderId())
                .isEqualTo(OrderId.of("order-1"));

        assertThat(publisher.published.getEventType())
                .isEqualTo(OrderEventType.CREATED);

        assertThat(publisher.published.getSchemaVersion())
                .isEqualTo(OrderEvent.CURRENT_SCHEMA_VERSION);

        assertThat(receipt.eventId())
                .isEqualTo(publisher.published.getEventId());

        assertThat(receipt.topic()).isEqualTo("order-events");
        assertThat(receipt.partition()).isEqualTo(1);
        assertThat(receipt.offset()).isEqualTo(42L);
    }

    @Test
    void gonderimHatasiKaybolanEventiTasiyanIstisnayaCevrilir() {

        OrderEventPublisherPort failing = event ->
                CompletableFuture.failedFuture(
                        new IllegalStateException("broker kapalı"));

        assertThatThrownBy(() ->
                new PublishOrderEventService(failing)
                        .publish(COMMAND)
                        .join())
                .isInstanceOf(CompletionException.class)
                .cause()
                .isInstanceOf(OrderEventPublishFailedException.class)
                .extracting(error ->
                        ((OrderEventPublishFailedException) error).getEventId())
                .isNotNull();
    }

    @Test
    void yenidenYayinAyniEventIdIleGonderilir() {

        RecordingPublisher publisher = new RecordingPublisher();

        UUID eventId = UUID.randomUUID();

        new PublishOrderEventService(publisher)
                .publish(PublishOrderEventCommand.replay(
                        OrderId.of("order-1"),
                        OrderEventType.CREATED,
                        eventId
                ))
                .join();

        assertThat(publisher.published.getEventId()).isEqualTo(eventId);

        assertThat(publisher.published.getSchemaVersion())
                .isEqualTo(OrderEvent.CURRENT_SCHEMA_VERSION);
    }

    @Test
    void hataninKokNedeniKorunur() {

        OrderEventPublisherPort failing = event ->
                CompletableFuture.failedFuture(
                        new IllegalStateException("broker kapalı"));

        assertThatThrownBy(() ->
                new PublishOrderEventService(failing)
                        .publish(COMMAND)
                        .join())
                .cause()
                .cause()
                .isInstanceOf(IllegalStateException.class)
                .hasMessage("broker kapalı");
    }
}
