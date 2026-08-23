package com.example.kafkalab.adapter.out.persistence;

import com.example.kafkalab.application.port.out.ProcessedEventPort;
import com.example.kafkalab.domain.model.ConsumerName;
import lombok.RequiredArgsConstructor;
import org.springframework.stereotype.Component;

import java.time.Instant;
import java.util.UUID;

/**
 * {@link ProcessedEventPort}'un PostgreSQL uygulaması (Ders 9).
 *
 * <p>Burada kendi transaction'ı açılmaz: çağıran use case zaten bir
 * transaction içindedir ve damganın iş güncellemesiyle birlikte commit
 * olması gerekir.
 *
 * <p>"Önce sor, sonra yaz" iki teslimatın aynı anda çalışması hâlinde
 * yarışa açıktır. Yarışı çözen şey bu kod değil, tablonun birincil
 * anahtarıdır: ikinci yazma girişimi hata alır, transaction geri alınır
 * ve event yeniden teslim edildiğinde sorgu damgayı görür. Doğruluk
 * uygulamada değil, veritabanı kısıtındadır.
 */
@Component
@RequiredArgsConstructor
public class ProcessedEventPersistenceAdapter implements ProcessedEventPort {

    private final ProcessedEventJpaRepository repository;

    @Override
    public boolean isProcessed(UUID eventId, ConsumerName consumer) {

        return repository.existsById(EventConsumerKey.of(eventId, consumer));
    }

    @Override
    public void markProcessed(
            UUID eventId,
            ConsumerName consumer,
            Instant processedAt) {

        repository.save(
                ProcessedEventEntity.of(eventId, consumer, processedAt)
        );
    }
}
