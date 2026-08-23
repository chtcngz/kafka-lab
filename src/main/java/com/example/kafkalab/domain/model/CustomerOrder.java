package com.example.kafkalab.domain.model;

import com.example.kafkalab.domain.exception.InvalidOrderEventException;
import lombok.EqualsAndHashCode;
import lombok.Getter;
import lombok.ToString;

import java.time.Instant;

/**
 * Siparişin işlenmiş event özeti — laboratuvarın kalıcı iş durumu
 * (Ders 9).
 *
 * <p>Idempotency'nin gözlemlenebilmesi için ölçülebilir bir yan etkiye
 * ihtiyaç vardır: aynı event iki kez teslim edildiğinde
 * {@link #getHandledEventCount()} bir kez artmalıdır. Log satırı bunu
 * kanıtlamaz, veritabanındaki sayaç kanıtlar.
 *
 * <p>Değişmezdir; durum değişimi yeni bir nesne döndürür
 * ({@link #apply(OrderEvent)}). Sıra kontrolü (CREATED → PAID → SHIPPED)
 * burada <b>yoktur</b>; o kural Ders 10'da eklenecektir.
 */
@Getter
@EqualsAndHashCode
@ToString
public final class CustomerOrder {

    private final OrderId orderId;
    private final int handledEventCount;
    private final OrderEventType lastEventType;
    private final Instant lastEventAt;

    private CustomerOrder(
            OrderId orderId,
            int handledEventCount,
            OrderEventType lastEventType,
            Instant lastEventAt) {

        this.orderId = require(orderId, "orderId");
        this.lastEventType = require(lastEventType, "lastEventType");
        this.lastEventAt = require(lastEventAt, "lastEventAt");

        if (handledEventCount < 1) {
            throw new InvalidOrderEventException(
                    "handledEventCount 1'den küçük olamaz: "
                            + handledEventCount
            );
        }

        this.handledEventCount = handledEventCount;
    }

    /**
     * Siparişin ilk eventini işler; sayaç {@code 1} olarak başlar.
     */
    public static CustomerOrder startWith(OrderEvent event) {

        require(event, "event");

        return new CustomerOrder(
                event.getOrderId(),
                1,
                event.getEventType(),
                event.getOccurredAt()
        );
    }

    /**
     * Veritabanındaki satırı domain modeline geri yükler.
     */
    public static CustomerOrder restore(
            OrderId orderId,
            int handledEventCount,
            OrderEventType lastEventType,
            Instant lastEventAt) {

        return new CustomerOrder(
                orderId,
                handledEventCount,
                lastEventType,
                lastEventAt
        );
    }

    /**
     * Yeni bir eventi bu siparişe uygular ve güncellenmiş bir nesne
     * döndürür.
     *
     * @throws InvalidOrderEventException event başka bir siparişe aitse;
     *                                    bu kalıcı bir hatadır, tekrar
     *                                    denemek sonucu değiştirmez
     */
    public CustomerOrder apply(OrderEvent event) {

        require(event, "event");

        if (!orderId.equals(event.getOrderId())) {
            throw new InvalidOrderEventException(
                    "Event başka bir siparişe ait. beklenen="
                            + orderId + ", gelen=" + event.getOrderId()
            );
        }

        return new CustomerOrder(
                orderId,
                handledEventCount + 1,
                event.getEventType(),
                event.getOccurredAt()
        );
    }

    private static <T> T require(T value, String field) {

        if (value == null) {
            throw new InvalidOrderEventException(field + " zorunludur");
        }

        return value;
    }
}
