package com.example.kafkalab.application.port.out;

import java.util.UUID;

/**
 * Yayınlanan eventin brokerdaki yerini bildiren makbuz.
 *
 * @param eventId   yayınlanan eventin kimliği
 * @param topic     eventin yazıldığı topic
 * @param partition eventin yazıldığı partition
 * @param offset    partition içindeki offset
 */
public record PublishReceipt(
        UUID eventId,
        String topic,
        int partition,
        long offset
) {
}
