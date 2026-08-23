package com.example.kafkalab.adapter.out.persistence;

import com.example.kafkalab.domain.model.CustomerOrder;
import com.example.kafkalab.domain.model.OrderEventType;
import com.example.kafkalab.domain.model.OrderId;
import jakarta.persistence.Column;
import jakarta.persistence.Entity;
import jakarta.persistence.EnumType;
import jakarta.persistence.Enumerated;
import jakarta.persistence.Id;
import jakarta.persistence.Table;
import lombok.AccessLevel;
import lombok.Getter;
import lombok.NoArgsConstructor;

import java.time.Instant;

/**
 * {@code customer_order} tablosunun JPA karşılığı.
 *
 * <p>Domain modeli {@link CustomerOrder} ile bilerek ayrıdır: tablo
 * biçimi ile iş modeli aynı hızda değişmez. Çeviri tek yönde ve tek
 * yerde yapılır — {@link #from(CustomerOrder)} ve {@link #toDomain()}.
 *
 * <p>Enum {@link EnumType#STRING} ile saklanır; {@code ORDINAL} olsaydı
 * enum sırası değiştiğinde eski satırlar sessizce başka bir tipe
 * dönüşürdü.
 */
@Entity
@Table(name = "customer_order")
@Getter
@NoArgsConstructor(access = AccessLevel.PROTECTED)
public class CustomerOrderEntity {

    @Id
    @Column(name = "order_id", nullable = false, updatable = false,
            length = 100)
    private String orderId;

    @Column(name = "handled_event_count", nullable = false)
    private int handledEventCount;

    @Enumerated(EnumType.STRING)
    @Column(name = "last_event_type", nullable = false, length = 30)
    private OrderEventType lastEventType;

    @Column(name = "last_event_at", nullable = false)
    private Instant lastEventAt;

    private CustomerOrderEntity(
            String orderId,
            int handledEventCount,
            OrderEventType lastEventType,
            Instant lastEventAt) {

        this.orderId = orderId;
        this.handledEventCount = handledEventCount;
        this.lastEventType = lastEventType;
        this.lastEventAt = lastEventAt;
    }

    static CustomerOrderEntity from(CustomerOrder order) {

        return new CustomerOrderEntity(
                order.getOrderId().getValue(),
                order.getHandledEventCount(),
                order.getLastEventType(),
                order.getLastEventAt()
        );
    }

    /**
     * Satırı, mevcut entity üzerinde günceller. Yeni bir entity
     * {@code merge} etmek yerine yönetilen nesneyi değiştirmek,
     * gereksiz bir {@code SELECT} ve kimlik karışıklığı yaratmaz.
     */
    void update(CustomerOrder order) {

        this.handledEventCount = order.getHandledEventCount();
        this.lastEventType = order.getLastEventType();
        this.lastEventAt = order.getLastEventAt();
    }

    CustomerOrder toDomain() {

        return CustomerOrder.restore(
                OrderId.of(orderId),
                handledEventCount,
                lastEventType,
                lastEventAt
        );
    }
}
