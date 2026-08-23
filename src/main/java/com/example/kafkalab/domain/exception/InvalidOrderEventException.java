package com.example.kafkalab.domain.exception;

/**
 * Kalıcı (permanent) hata: aynı event tekrar denendiğinde de başarısız olur.
 *
 * <p>Retry mekanizmaları bu tipi <b>retry edilmez</b> olarak işaretler;
 * event doğrudan DLT'ye gider. Bkz. {@code KafkaErrorConfiguration} ve
 * {@code OrderEventConsumer#consume} üzerindeki {@code @RetryableTopic}.
 */
public class InvalidOrderEventException extends RuntimeException {

    public InvalidOrderEventException(String message) {
        super(message);
    }

    public InvalidOrderEventException(String message, Throwable cause) {
        super(message, cause);
    }
}
