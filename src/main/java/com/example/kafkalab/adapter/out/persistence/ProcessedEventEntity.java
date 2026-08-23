package com.example.kafkalab.adapter.out.persistence;

import com.example.kafkalab.domain.model.ConsumerName;
import jakarta.persistence.Column;
import jakarta.persistence.EmbeddedId;
import jakarta.persistence.Entity;
import jakarta.persistence.PostLoad;
import jakarta.persistence.PostPersist;
import jakarta.persistence.Table;
import jakarta.persistence.Transient;
import lombok.AccessLevel;
import lombok.Getter;
import lombok.NoArgsConstructor;
import org.springframework.data.domain.Persistable;

import java.time.Instant;
import java.util.UUID;

/**
 * {@code processed_event} tablosunun JPA karşılığı — inbox damgası.
 *
 * <p>Bu sınıf domain modeli <b>değildir</b>: tablo şemasının biçimini
 * taşır, iş kuralı taşımaz.
 *
 * <p>Sınıf {@link Persistable} uygular. Sebebi idempotency'nin ta
 * kendisidir: anahtarı dışarıdan atanmış bir entity'de Spring Data
 * varsayılan olarak {@code merge} çağırır ve mevcut satırı sessizce
 * <b>günceller</b>. O durumda ikinci teslimat birincil anahtar hatası
 * almaz, yani veritabanı kısıtı bizi korumaz. Yeni kurulan bir nesne
 * {@code isNew() == true} bildirince Spring Data {@code persist} (yani
 * {@code INSERT}) çağırır; aynı damga ikinci kez yazılmaya çalışılırsa
 * transaction hata alır.
 *
 * <p>{@code persisted} bayrağı olmadan {@code isNew()} her zaman
 * {@code true} dönerdi ve bu sefer {@code deleteAll()} gibi çağrılar
 * sessizce hiçbir şey yapmazdı: Spring Data "yeni" saydığı bir kaydı
 * silmeye çalışmaz. Bayrak, veritabanından okunan ya da yazılan kaydı
 * artık kalıcı olarak işaretler.
 */
@Entity
@Table(name = "processed_event")
@Getter
@NoArgsConstructor(access = AccessLevel.PROTECTED)
public class ProcessedEventEntity implements Persistable<EventConsumerKey> {

    @EmbeddedId
    private EventConsumerKey id;

    @Column(name = "processed_at", nullable = false)
    private Instant processedAt;

    @Transient
    private boolean persisted;

    private ProcessedEventEntity(EventConsumerKey id, Instant processedAt) {

        this.id = id;
        this.processedAt = processedAt;
    }

    static ProcessedEventEntity of(
            UUID eventId,
            ConsumerName consumer,
            Instant processedAt) {

        return new ProcessedEventEntity(
                EventConsumerKey.of(eventId, consumer),
                processedAt
        );
    }

    @Override
    public boolean isNew() {
        return !persisted;
    }

    @PostLoad
    @PostPersist
    void markPersisted() {
        this.persisted = true;
    }
}
