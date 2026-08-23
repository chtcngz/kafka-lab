package com.example.kafkalab.application;

import com.example.kafkalab.event.OrderEvent;
import com.example.kafkalab.event.OrderEventType;
import com.example.kafkalab.exception.InvalidOrderEventException;
import com.example.kafkalab.exception.TemporaryOrderServiceException;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Service;

/**
 * Laboratuvarın iş mantığı katmanı.
 *
 * <p>Listener yalnızca Kafka ile konuşur; hangi eventin başarılı olacağına,
 * hangisinin geçici ya da kalıcı hata üreteceğine burası karar verir. Böylece
 * Ders 7 (blocking retry) ve Ders 8 (non-blocking retry) listener'ları aynı
 * davranışı paylaşır ve iki strateji birebir karşılaştırılabilir.
 *
 * <p>Hata üretimi {@code orderId} değerine göre yapılır:
 *
 * <table>
 *   <caption>Senaryolar</caption>
 *   <tr><th>orderId</th><th>Davranış</th></tr>
 *   <tr><td>invalid</td><td>Kalıcı hata; retry edilmemeli, doğrudan DLT</td></tr>
 *   <tr><td>always-fail</td><td>Her denemede geçici hata; sonunda DLT</td></tr>
 *   <tr><td>retry</td><td>İlk iki denemede geçici hata, üçüncüde başarı</td></tr>
 *   <tr><td>ordering-demo</td><td>CREATED gecikir, PAID önce işlenir</td></tr>
 *   <tr><td>diğer</td><td>İlk denemede başarı</td></tr>
 * </table>
 */
@Service
public class OrderProcessingService {

    private static final Logger log =
            LoggerFactory.getLogger(OrderProcessingService.class);

    /**
     * @param event   işlenecek event
     * @param attempt kaçıncı teslim denemesi olduğu; 1 tabanlıdır
     */
    public void process(OrderEvent event, int attempt) {

        simulateFailure(event, attempt);

        log.info(
                "Event başarıyla işlendi. eventId={}, orderId={}, attempt={}",
                event.eventId(),
                event.orderId(),
                attempt
        );
    }

    private void simulateFailure(OrderEvent event, int attempt) {

        /*
         * Kalıcı hata: tekrar denemek sonucu değiştirmez.
         */
        if ("invalid".equalsIgnoreCase(event.orderId())) {
            throw new InvalidOrderEventException(
                    "Geçersiz orderId: " + event.orderId()
            );
        }

        /*
         * Her denemede başarısız olur ve sonunda DLT'ye gider.
         */
        if ("always-fail".equalsIgnoreCase(event.orderId())) {
            throw new TemporaryOrderServiceException(
                    "Servis hâlâ kullanılamıyor"
            );
        }

        /*
         * İlk iki teslimatta başarısız, üçüncüde başarılı.
         */
        if ("retry".equalsIgnoreCase(event.orderId())
                && attempt < 3) {

            throw new TemporaryOrderServiceException(
                    "Geçici servis hatası"
            );
        }

        /*
         * Ordering deneyi: CREATED gecikirken PAID ana topic'te ilerler.
         * Non-blocking retry'de sıralama garantisinin kaybolduğunu gösterir.
         */
        if ("ordering-demo".equalsIgnoreCase(event.orderId())
                && event.eventType() == OrderEventType.CREATED
                && attempt < 3) {

            throw new TemporaryOrderServiceException(
                    "CREATED eventi geçici olarak işlenemedi"
            );
        }
    }
}
