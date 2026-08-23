package com.example.kafkalab.infrastructure;

import java.util.UUID;

public record PublishResponse(
        boolean success,
        String code,
        String message,
        UUID eventId,
        String topic,
        Integer partition,
        Long offset
) {
}