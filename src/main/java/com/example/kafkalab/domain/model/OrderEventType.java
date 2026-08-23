package com.example.kafkalab.domain.model;

/**
 * Sipariş yaşam döngüsündeki event tipleri.
 */
public enum OrderEventType {
    CREATED,
    PAID,
    SHIPPED,
    CANCELLED
}
