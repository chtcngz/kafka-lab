package com.example.kafkalab.adapter.out.persistence;

import com.example.kafkalab.application.port.out.DeliveryLogPort;
import com.example.kafkalab.domain.model.ConsumerName;
import com.example.kafkalab.domain.model.DeliveryAttempt;
import lombok.RequiredArgsConstructor;
import org.springframework.stereotype.Component;
import org.springframework.transaction.annotation.Propagation;
import org.springframework.transaction.annotation.Transactional;

import java.time.Instant;
import java.util.Optional;
import java.util.UUID;

/**
 * {@link DeliveryLogPort}'un PostgreSQL uygulaması (Ders 9).
 *
 * <p>{@code REQUIRES_NEW}: sayaç, iş transaction'ından bağımsız commit
 * edilir. Aynı transaction'ı paylaşsalardı başarısız bir teslimat
 * sayacı da geri alır, "üçüncü denemede başarılı ol" senaryosu sonsuza
 * kadar birinci denemede kalırdı.
 *
 * <p>Sayaç oku-artır-yaz ile güncellenir. Aynı {@code eventId} aynı
 * partition'a düştüğü ve bir partition'ı tek bir consumer thread'i
 * işlediği için bu laboratuvarda yarış oluşmaz. Genel bir çözüm için
 * tek ifadelik bir upsert gerekir:
 * {@code INSERT ... ON CONFLICT ... DO UPDATE SET attempt_count = attempt_count + 1}.
 */
@Component
@RequiredArgsConstructor
public class DeliveryLogPersistenceAdapter implements DeliveryLogPort {

    private final EventDeliveryJpaRepository repository;

    @Override
    @Transactional(propagation = Propagation.REQUIRES_NEW)
    public DeliveryAttempt recordDelivery(
            UUID eventId,
            ConsumerName consumer,
            Instant seenAt) {

        EventConsumerKey key = EventConsumerKey.of(eventId, consumer);

        int attempt = repository.findById(key)
                .map(delivery -> delivery.registerDelivery(seenAt))
                .orElseGet(() -> repository.save(
                        EventDeliveryEntity.firstDelivery(
                                eventId, consumer, seenAt
                        )
                ).getAttemptCount());

        return DeliveryAttempt.of(attempt);
    }

    @Override
    @Transactional(readOnly = true)
    public Optional<DeliveryAttempt> findAttempt(
            UUID eventId,
            ConsumerName consumer) {

        return repository
                .findById(EventConsumerKey.of(eventId, consumer))
                .map(EventDeliveryEntity::getAttemptCount)
                .map(DeliveryAttempt::of);
    }
}
