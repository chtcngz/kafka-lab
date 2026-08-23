package com.example.kafkalab.application.usecase;

import com.example.kafkalab.domain.model.DeliveryAttempt;
import com.example.kafkalab.domain.model.OrderEvent;

/**
 * Inbound port — "gelen bir sipariş eventini işle".
 *
 * <p>Ders 7 (blocking retry) ve Ders 8 (non-blocking retry) listener'ları
 * aynı portu çağırır; bu yüzden iki retry stratejisi birebir
 * karşılaştırılabilir. Listener'lar yalnızca Kafka ile konuşur, kararı
 * bu port arkasındaki domain verir.
 */
public interface ProcessOrderEventUseCase {

    /**
     * @param event   işlenecek event
     * @param attempt kaçıncı teslim denemesi olduğu
     */
    void process(OrderEvent event, DeliveryAttempt attempt);
}
