package com.example.kafkalab.domain.model;

import com.example.kafkalab.domain.exception.InvalidOrderEventException;
import lombok.AccessLevel;
import lombok.EqualsAndHashCode;
import lombok.Getter;
import lombok.RequiredArgsConstructor;

/**
 * Sipariş kimliği; aynı zamanda Kafka partition anahtarıdır.
 *
 * <p>Value object olmasının iki kazancı var: kimliğin boş olamayacağı
 * kuralı tek bir yerde durur ve bu laboratuvarda hangi senaryonun
 * çalışacağını kimliğin kendisi bilir ({@link #scenario()}).
 */
@Getter
@EqualsAndHashCode
@RequiredArgsConstructor(access = AccessLevel.PRIVATE)
public final class OrderId {

    private final String value;

    public static OrderId of(String value) {

        if (value == null || value.isBlank()) {
            throw new InvalidOrderEventException(
                    "orderId boş olamaz"
            );
        }

        return new OrderId(value.trim());
    }

    /**
     * @return bu siparişin laboratuvar senaryosu
     */
    LabScenario scenario() {
        return LabScenario.forOrderId(value);
    }

    @Override
    public String toString() {
        return value;
    }
}
