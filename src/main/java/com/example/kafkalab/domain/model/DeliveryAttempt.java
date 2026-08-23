package com.example.kafkalab.domain.model;

import lombok.AccessLevel;
import lombok.EqualsAndHashCode;
import lombok.Getter;
import lombok.RequiredArgsConstructor;

/**
 * Bir eventin kaçıncı kez teslim edildiğini taşıyan value object.
 *
 * <p>1 tabanlıdır: ilk teslimat {@code 1}, ilk retry {@code 2}. Çıplak
 * {@code int} yerine bu tipi kullanmak, "0 tabanlı mı 1 tabanlı mı"
 * belirsizliğini ve yanlışlıkla başka bir sayacın geçirilmesini engeller.
 */
@Getter
@EqualsAndHashCode
@RequiredArgsConstructor(access = AccessLevel.PRIVATE)
public final class DeliveryAttempt {

    private final int number;

    public static DeliveryAttempt first() {
        return new DeliveryAttempt(1);
    }

    public static DeliveryAttempt of(int number) {

        if (number < 1) {
            throw new IllegalArgumentException(
                    "Teslim denemesi 1 tabanlıdır, alınan değer: " + number
            );
        }

        return new DeliveryAttempt(number);
    }

    public DeliveryAttempt next() {
        return new DeliveryAttempt(number + 1);
    }

    /**
     * @return denemenin verilen sınırdan önce olup olmadığı; örneğin
     * {@code isBefore(3)} ilk iki teslimat için {@code true} döner
     */
    public boolean isBefore(int limit) {
        return number < limit;
    }

    public boolean isFirst() {
        return number == 1;
    }

    @Override
    public String toString() {
        return Integer.toString(number);
    }
}
