package com.example.kafkalab.adapter.out.persistence;

import com.example.kafkalab.domain.model.ConsumerName;
import jakarta.persistence.Column;
import jakarta.persistence.EmbeddedId;
import jakarta.persistence.Entity;
import jakarta.persistence.Table;
import lombok.AccessLevel;
import lombok.Getter;
import lombok.NoArgsConstructor;

import java.time.Instant;
import java.util.UUID;

/**
 * {@code event_delivery} tablosunun JPA karşılığı — kalıcı teslim sayacı.
 *
 * <p>Inbox damgasının aksine bu satır güncellenir: her teslimatta sayaç
 * bir artar. Bu yüzden {@code Persistable} uygulanmaz; Spring Data'nın
 * {@code merge} davranışı burada doğrudur.
 */
@Entity
@Table(name = "event_delivery")
@Getter
@NoArgsConstructor(access = AccessLevel.PROTECTED)
public class EventDeliveryEntity {

    @EmbeddedId
    private EventConsumerKey id;

    @Column(name = "attempt_count", nullable = false)
    private int attemptCount;

    @Column(name = "first_seen_at", nullable = false, updatable = false)
    private Instant firstSeenAt;

    @Column(name = "last_seen_at", nullable = false)
    private Instant lastSeenAt;

    private EventDeliveryEntity(EventConsumerKey id, Instant seenAt) {

        this.id = id;
        this.attemptCount = 1;
        this.firstSeenAt = seenAt;
        this.lastSeenAt = seenAt;
    }

    static EventDeliveryEntity firstDelivery(
            UUID eventId,
            ConsumerName consumer,
            Instant seenAt) {

        return new EventDeliveryEntity(
                EventConsumerKey.of(eventId, consumer),
                seenAt
        );
    }

    /**
     * Yeni bir teslimatı sayar.
     *
     * @return güncellenmiş teslim denemesi numarası
     */
    int registerDelivery(Instant seenAt) {

        this.attemptCount = attemptCount + 1;
        this.lastSeenAt = seenAt;

        return attemptCount;
    }
}
