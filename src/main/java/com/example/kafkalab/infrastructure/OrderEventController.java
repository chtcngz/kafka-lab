package com.example.kafkalab.infrastructure;

import com.example.kafkalab.event.OrderEvent;
import com.example.kafkalab.event.OrderEventType;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.web.bind.annotation.*;

import java.time.Instant;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;

@RestController
@RequestMapping("/orders")
@Slf4j
@RequiredArgsConstructor
public class OrderEventController {

    private final KafkaTemplate<String, Object> kafkaTemplate;

    @PostMapping("/{orderId}/events")
    public CompletableFuture<ResponseEntity<PublishResponse>> publish(
            @PathVariable String orderId,
            @RequestParam OrderEventType type) {

        OrderEvent event = new OrderEvent(
                UUID.randomUUID(),
                1,
                type,
                orderId,
                Instant.now()
        );

        return kafkaTemplate
                .send("order-events", orderId, event)
                .handle((result, error) -> {

                    if (error != null) {
                        Throwable cause = unwrap(error);

                        log.error(
                                "Event gönderilemedi. eventId={}, orderId={}",
                                event.eventId(),
                                orderId,
                                cause
                        );

                        return ResponseEntity
                                .status(HttpStatus.SERVICE_UNAVAILABLE)
                                .body(new PublishResponse(
                                        false,
                                        "KAFKA_PUBLISH_FAILED",
                                        "Sipariş eventi gönderilemedi.",
                                        event.eventId(),
                                        null,
                                        null,
                                        null
                                ));
                    }

                    var metadata = result.getRecordMetadata();

                    return ResponseEntity.ok(
                            new PublishResponse(
                                    true,
                                    "EVENT_PUBLISHED",
                                    "Sipariş eventi gönderildi.",
                                    event.eventId(),
                                    metadata.topic(),
                                    metadata.partition(),
                                    metadata.offset()
                            )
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