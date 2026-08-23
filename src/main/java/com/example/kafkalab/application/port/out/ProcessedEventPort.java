package com.example.kafkalab.application.port.out;

import com.example.kafkalab.domain.model.ConsumerName;

import java.time.Instant;
import java.util.UUID;

/**
 * Outbound port — inbox (Ders 9).
 *
 * <p>"Bu eventi daha önce işledim mi?" sorusunun cevabı kalıcı bir yerde
 * durmalıdır: Kafka en az bir kez teslim eder ve uygulama yeniden
 * başladığında bellekteki hiçbir iz kalmaz.
 *
 * <p>{@link #markProcessed} çağrısı, iş güncellemesiyle <b>aynı</b>
 * transaction içinde yapılır. İkisi birlikte commit olur ya da birlikte
 * geri alınır; arada bir pencere kalmaz.
 */
public interface ProcessedEventPort {

    /**
     * @return event bu tüketici tarafından daha önce işlendiyse
     * {@code true}
     */
    boolean isProcessed(UUID eventId, ConsumerName consumer);

    /**
     * Eventi işlenmiş olarak damgalar.
     *
     * <p>Aynı damga ikinci kez yazılmaya çalışılırsa depo birincil anahtar
     * ihlali üretir; bu, iki teslimatın yarıştığı anlamına gelir ve
     * transaction'ın geri alınması doğru davranıştır.
     */
    void markProcessed(UUID eventId, ConsumerName consumer, Instant processedAt);
}
