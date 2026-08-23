package com.example.kafkalab.domain.model;

import com.example.kafkalab.domain.exception.InvalidOrderEventException;
import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Ders 9 — inbox anahtarının ikinci parçası.
 */
class ConsumerNameTest {

    @Test
    void bosAdKabulEdilmez() {

        assertThatThrownBy(() -> ConsumerName.of("  "))
                .isInstanceOf(InvalidOrderEventException.class);

        assertThatThrownBy(() -> ConsumerName.of(null))
                .isInstanceOf(InvalidOrderEventException.class);
    }

    @Test
    void sutunGenisliginiAsanAdKabulEdilmez() {

        assertThatThrownBy(() -> ConsumerName.of("a".repeat(101)))
                .isInstanceOf(InvalidOrderEventException.class)
                .hasMessageContaining("100");
    }

    @Test
    void ayniAdDegereGoreEsittir() {

        assertThat(ConsumerName.of(" order-service "))
                .isEqualTo(ConsumerName.of("order-service"))
                .hasToString("order-service");
    }
}
