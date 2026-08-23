package com.example.kafkalab.domain.exception;

/**
 * Geçici (transient) hata: aynı event daha sonra tekrar denendiğinde
 * başarılı olabilir.
 *
 * <p>Blocking retry'de {@code DefaultErrorHandler}, non-blocking retry'de
 * {@code @RetryableTopic} bu tipi yeniden dener.
 */
public class TemporaryOrderServiceException extends RuntimeException {

    public TemporaryOrderServiceException(String message) {
        super(message);
    }

    public TemporaryOrderServiceException(String message, Throwable cause) {
        super(message, cause);
    }
}
