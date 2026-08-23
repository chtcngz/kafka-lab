package com.example.kafkalab.application.port.out;

import com.example.kafkalab.domain.model.ConsumerName;
import com.example.kafkalab.domain.model.DeliveryAttempt;

import java.time.Instant;
import java.util.Optional;
import java.util.UUID;

/**
 * Outbound port — kalıcı teslim sayacı (Ders 9).
 *
 * <p>Non-blocking retry'de teslim denemesi Kafka header'ında taşınır
 * (Ders 8). Blocking retry'de böyle bir header yoktur; deneme sayısını
 * uygulamanın kendisi saymak zorundadır. Ders 7'de bu sayaç bellekteydi
 * ve uygulama yeniden başladığında sıfırlanıyordu.
 *
 * <p>Sayaç, iş transaction'ından <b>bağımsız</b> commit edilir: teslimat
 * başarısız olup transaction geri alınsa bile "bir kez daha denendi"
 * bilgisi kaybolmamalıdır.
 */
public interface DeliveryLogPort {

    /**
     * Yeni bir teslimatı kaydeder.
     *
     * @return bu eventin kaçıncı teslimatı olduğu; ilk teslimat {@code 1}
     */
    DeliveryAttempt recordDelivery(
            UUID eventId,
            ConsumerName consumer,
            Instant seenAt);

    /**
     * @return eventin şimdiye kadarki teslim sayısı; hiç teslim
     * edilmediyse boş
     */
    Optional<DeliveryAttempt> findAttempt(UUID eventId, ConsumerName consumer);
}
