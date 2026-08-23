package com.example.kafkalab.adapter.messaging;

import com.example.kafkalab.domain.model.OrderEvent;
import com.example.kafkalab.domain.model.OrderEventType;
import com.example.kafkalab.domain.model.OrderId;
import org.junit.jupiter.api.Test;
import org.springframework.kafka.support.serializer.JacksonJsonDeserializer;
import org.springframework.kafka.support.serializer.JacksonJsonSerializer;

import java.nio.charset.StandardCharsets;
import java.time.Instant;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Wire sözleşmesinin (JSON) korunduğunu doğrular.
 *
 * <p>Domain modeli serbestçe değişebilir; ancak Kafka'ya yazılan alan
 * adları dışarıya verilmiş bir sözdür. Bu test o sözü tutar.
 */
class OrderEventMessageTest {

    private static final String TOPIC = OrderEventTopics.MAIN;

    private static OrderEvent sampleEvent() {

        return OrderEvent.restore(
                java.util.UUID.fromString(
                        "11111111-2222-3333-4444-555555555555"),
                1,
                OrderEventType.PAID,
                OrderId.of("order-1"),
                Instant.parse("2026-01-01T10:15:30Z")
        );
    }

    @Test
    void domainModeliVeMesajBirbirineCevrilebilir() {

        OrderEvent event = sampleEvent();

        OrderEvent roundTrip = OrderEventMessage.from(event).toDomain();

        assertThat(roundTrip).isEqualTo(event);
    }

    @Test
    void jsonAlanAdlariSozlesmeyeUygundur() {

        OrderEventMessage message =
                OrderEventMessage.from(sampleEvent());

        byte[] payload;

        try (var serializer =
                     new JacksonJsonSerializer<OrderEventMessage>()) {

            payload = serializer.serialize(TOPIC, message);
        }

        assertThat(new String(payload, StandardCharsets.UTF_8))
                .contains("\"eventId\"")
                .contains("\"schemaVersion\"")
                .contains("\"eventType\"")
                .contains("\"orderId\"")
                .contains("\"occurredAt\"")
                .contains("\"PAID\"")
                .contains("\"order-1\"");
    }

    @Test
    void kafkadanOkunanJsonDomainModeline_cevrilir() {

        OrderEventMessage message =
                OrderEventMessage.from(sampleEvent());

        byte[] payload;

        try (var serializer =
                     new JacksonJsonSerializer<OrderEventMessage>()) {

            payload = serializer.serialize(TOPIC, message);
        }

        OrderEventMessage decoded;

        try (var deserializer =
                     new JacksonJsonDeserializer<>(OrderEventMessage.class)) {

            decoded = deserializer.deserialize(TOPIC, payload);
        }

        assertThat(decoded.toDomain()).isEqualTo(sampleEvent());
    }
}
