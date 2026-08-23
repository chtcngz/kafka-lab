package com.example.kafkalab.domain.model;

import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class DeliveryAttemptTest {

    @Test
    void ilkDenemeBirdenBaslar() {

        DeliveryAttempt first = DeliveryAttempt.first();

        assertThat(first.getNumber()).isEqualTo(1);
        assertThat(first.isFirst()).isTrue();
        assertThat(first).hasToString("1");
    }

    @Test
    void sonrakiDenemeYeniBirDegerUretir() {

        DeliveryAttempt first = DeliveryAttempt.first();
        DeliveryAttempt second = first.next();

        assertThat(second.getNumber()).isEqualTo(2);
        assertThat(first.getNumber()).isEqualTo(1);
    }

    @Test
    void sifirVeAltiDenemeNumarasiKabulEdilmez() {

        assertThatThrownBy(() -> DeliveryAttempt.of(0))
                .isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void isBeforeVerilenSinirlaKarsilastirir() {

        assertThat(DeliveryAttempt.of(2).isBefore(3)).isTrue();
        assertThat(DeliveryAttempt.of(3).isBefore(3)).isFalse();
    }
}
