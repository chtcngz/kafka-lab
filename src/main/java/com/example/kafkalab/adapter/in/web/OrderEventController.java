package com.example.kafkalab.adapter.in.web;

import com.example.kafkalab.application.port.in.PublishOrderEventCommand;
import com.example.kafkalab.application.port.in.PublishOrderEventUseCase;
import com.example.kafkalab.application.port.out.OrderEventPublishFailedException;
import com.example.kafkalab.domain.exception.InvalidOrderEventException;
import com.example.kafkalab.domain.model.OrderEventType;
import com.example.kafkalab.domain.model.OrderId;
import lombok.RequiredArgsConstructor;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.ExceptionHandler;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;

import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;

/**
 * Inbound adapter — laboratuvarın HTTP girişi.
 *
 * <p>Yalnızca HTTP ile ilgilenir: isteği bir komuta çevirir, use case'i
 * çağırır, sonucu HTTP cevabına döndürür. Kafka'yı görmez; hangi topic'e
 * yazıldığını bilmez.
 *
 * <pre>
 * curl -X POST "http://localhost:8080/orders/order-1/events?type=CREATED"
 * </pre>
 *
 * <p>Ders 9'un duplicate laboratuvarı için aynı event ikinci kez
 * gönderilebilir:
 *
 * <pre>
 * curl -X POST "http://localhost:8080/orders/order-1/events?type=CREATED&amp;eventId=&lt;uuid&gt;"
 * </pre>
 */
@RestController
@RequestMapping("/orders")
@RequiredArgsConstructor
public class OrderEventController {

    private final PublishOrderEventUseCase publishOrderEvent;

    /**
     * @param eventId verilirse event yeni bir kimlik almaz, aynı kimlikle
     *                tekrar yayınlanır; tüketicinin duplicate görmesi
     *                böyle sağlanır (Ders 9)
     */
    @PostMapping("/{orderId}/events")
    public CompletableFuture<ResponseEntity<PublishResponse>> publish(
            @PathVariable String orderId,
            @RequestParam OrderEventType type,
            @RequestParam(required = false) UUID eventId) {

        OrderId identifier = OrderId.of(orderId);

        PublishOrderEventCommand command = eventId == null
                ? PublishOrderEventCommand.issue(identifier, type)
                : PublishOrderEventCommand.replay(identifier, type, eventId);

        return publishOrderEvent.publish(command)
                .handle((receipt, error) -> error == null
                        ? ResponseEntity.ok(PublishResponse.published(receipt))
                        : publishFailure(error));
    }

    /**
     * Sözleşmeye uymayan istek: event hiç üretilmedi, tekrar denemek
     * aynı sonucu verir.
     */
    @ExceptionHandler(InvalidOrderEventException.class)
    ResponseEntity<PublishResponse> onInvalidOrderEvent(
            InvalidOrderEventException exception) {

        return ResponseEntity
                .badRequest()
                .body(PublishResponse.rejected(exception.getMessage()));
    }

    /**
     * Broker'a yazılamadı. İstemci aynı isteği tekrar deneyebilir; hata
     * zaten use case içinde loglandı.
     */
    private static ResponseEntity<PublishResponse> publishFailure(
            Throwable error) {

        UUID eventId = unwrap(error)
                instanceof OrderEventPublishFailedException failure
                ? failure.getEventId()
                : null;

        return ResponseEntity
                .status(HttpStatus.SERVICE_UNAVAILABLE)
                .body(PublishResponse.publishFailed(eventId));
    }

    private static Throwable unwrap(Throwable error) {

        if (error instanceof CompletionException
                && error.getCause() != null) {

            return error.getCause();
        }

        return error;
    }
}
