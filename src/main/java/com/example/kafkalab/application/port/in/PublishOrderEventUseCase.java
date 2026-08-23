package com.example.kafkalab.application.port.in;

import com.example.kafkalab.application.port.out.PublishReceipt;

import java.util.concurrent.CompletableFuture;

/**
 * Inbound port — "bir sipariş eventi yayınla".
 *
 * <p>Bu portu web adapter'ı (REST) çağırır. İmzada hiçbir framework tipi
 * yoktur; yarın aynı use case'i bir CLI ya da gRPC adapter'ı da çağırabilir.
 */
public interface PublishOrderEventUseCase {

    /**
     * Eventi üretir ve yayınlar.
     *
     * <p>Gönderim asenkrondur (Ders 3): dönen future, broker onayı
     * geldiğinde tamamlanır. Başarısızlıkta future
     * {@link com.example.kafkalab.application.port.out.OrderEventPublishFailedException}
     * ile tamamlanır.
     */
    CompletableFuture<PublishReceipt> publish(PublishOrderEventCommand command);
}
