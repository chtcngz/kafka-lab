package com.example.kafkalab.domain.model;

import com.example.kafkalab.domain.exception.InvalidOrderEventException;
import lombok.AccessLevel;
import lombok.EqualsAndHashCode;
import lombok.Getter;
import lombok.RequiredArgsConstructor;

/**
 * Bir eventi işleyen mantıksal tüketicinin adı (Ders 9).
 *
 * <p>Inbox kaydı "bu event işlendi" değil, "bu event <b>bu tüketici</b>
 * tarafından işlendi" bilgisini taşır. Aynı eventi iki farklı tüketici
 * (örneğin sipariş işleme ve raporlama) işleyebilir; her biri kendi
 * damgasını basar. Bu yüzden ad, inbox anahtarının parçasıdır.
 *
 * <p>Değer bir Kafka consumer group adından gelebilir ama domain bunu
 * bilmez; bağlama {@code configuration} katmanında yapılır.
 */
@Getter
@EqualsAndHashCode
@RequiredArgsConstructor(access = AccessLevel.PRIVATE)
public final class ConsumerName {

    /**
     * Veritabanındaki {@code consumer_name} sütununun genişliği.
     */
    private static final int MAX_LENGTH = 100;

    private final String value;

    public static ConsumerName of(String value) {

        if (value == null || value.isBlank()) {
            throw new InvalidOrderEventException(
                    "consumerName boş olamaz"
            );
        }

        String trimmed = value.trim();

        if (trimmed.length() > MAX_LENGTH) {
            throw new InvalidOrderEventException(
                    "consumerName en fazla " + MAX_LENGTH
                            + " karakter olabilir: " + trimmed.length()
            );
        }

        return new ConsumerName(trimmed);
    }

    @Override
    public String toString() {
        return value;
    }
}
