package com.example.kafkalab.infrastructure.persistence;

import jakarta.persistence.Column;
import jakarta.persistence.Entity;
import jakarta.persistence.Id;
import jakarta.persistence.Table;
import lombok.AccessLevel;
import lombok.Getter;
import lombok.NoArgsConstructor;

import java.time.Instant;

@Entity
@Table(name = "order_event_effect")
@Getter
@NoArgsConstructor(access = AccessLevel.PROTECTED)
class OrderEventEffectEntity {

    @Id
    @Column(name = "order_id", nullable = false, length = 100)
    private String orderId;

    @Column(name = "applied_event_count", nullable = false)
    private long appliedEventCount;

    @Column(name = "updated_at", nullable = false)
    private Instant updatedAt;
}
