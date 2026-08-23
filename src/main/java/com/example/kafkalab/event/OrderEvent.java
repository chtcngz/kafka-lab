package com.example.kafkalab.event;

import java.time.Instant;
import java.util.UUID;

public record OrderEvent(
        UUID eventId,
        int schemaVersion,
        OrderEventType eventType,
        String orderId,
        Instant occurredAt
) {
}