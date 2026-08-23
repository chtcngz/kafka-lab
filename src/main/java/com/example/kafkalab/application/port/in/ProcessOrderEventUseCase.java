package com.example.kafkalab.application.port.in;

import com.example.kafkalab.domain.model.DeliveryAttempt;
import com.example.kafkalab.domain.model.OrderEvent;

/**
 * Inbound port — "gelen bir sipariş eventini işle".
 *
 * <p>Ders 7 (blocking retry) ve Ders 8 (non-blocking retry) listener'ları
 * aynı portu çağırır; bu yüzden iki retry stratejisi birebir
 * karşılaştırılabilir. Listener'lar yalnızca Kafka ile konuşur, kararı
 * bu port arkasındaki domain verir.
 *
 * <p>İki aşırı yüklemenin farkı, teslim denemesi bilgisinin nereden
 * geldiğidir (Ders 9).
 */
public interface ProcessOrderEventUseCase {

    /**
     * Teslim denemesini taşıma katmanı biliyorsa kullanılır.
     *
     * <p>Non-blocking retry'de deneme sayısı Kafka header'ında gelir.
     *
     * @param event   işlenecek event
     * @param attempt kaçıncı teslim denemesi olduğu
     */
    void process(OrderEvent event, DeliveryAttempt attempt);

    /**
     * Teslim denemesini taşıma katmanı bilmiyorsa kullanılır.
     *
     * <p>Blocking retry'de deneme sayısı hiçbir header'da taşınmaz;
     * uygulama bunu kalıcı teslim sayacından çözer
     * ({@link com.example.kafkalab.application.port.out.DeliveryLogPort}).
     *
     * @param event işlenecek event
     */
    void process(OrderEvent event);
}
