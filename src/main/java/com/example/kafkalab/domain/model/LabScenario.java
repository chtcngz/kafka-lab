package com.example.kafkalab.domain.model;

import com.example.kafkalab.domain.exception.InvalidOrderEventException;
import com.example.kafkalab.domain.exception.TemporaryOrderServiceException;

import java.util.Locale;

/**
 * Laboratuvarın iş kuralı: bir eventin hangi denemede başarılı olacağı,
 * hangi denemede geçici ya da kalıcı hata üreteceği.
 *
 * <p>Bu proje bir eğitim laboratuvarı olduğu için "iş mantığı" senaryonun
 * kendisidir; bu yüzden davranış application servisinde değil domain
 * modelinde durur (rich domain). Servis yalnızca senaryoyu tetikler ve
 * sonucu loglar.
 *
 * <p>Senaryo {@code orderId} değerinden çözülür:
 *
 * <table>
 *   <caption>Senaryolar</caption>
 *   <tr><th>orderId</th><th>Senaryo</th><th>Davranış</th></tr>
 *   <tr><td>invalid</td><td>{@link #PERMANENTLY_INVALID}</td>
 *       <td>Kalıcı hata; retry edilmez, doğrudan DLT</td></tr>
 *   <tr><td>always-fail</td><td>{@link #ALWAYS_TEMPORARILY_FAILS}</td>
 *       <td>Her denemede geçici hata; retry biter, DLT</td></tr>
 *   <tr><td>retry</td><td>{@link #RECOVERS_ON_THIRD_ATTEMPT}</td>
 *       <td>İlk iki denemede geçici hata, üçüncüde başarı</td></tr>
 *   <tr><td>ordering-demo</td><td>{@link #ORDERING_DEMO}</td>
 *       <td>CREATED gecikir, PAID önce işlenir</td></tr>
 *   <tr><td>diğer</td><td>{@link #SUCCEEDS_IMMEDIATELY}</td>
 *       <td>İlk denemede başarı</td></tr>
 * </table>
 */
public enum LabScenario {

    /**
     * Laboratuvarın mutlu yolu.
     */
    SUCCEEDS_IMMEDIATELY {
        @Override
        void verify(OrderEvent event, DeliveryAttempt attempt) {
            // Hata üretilmez.
        }
    },

    /**
     * Kalıcı hata: tekrar denemek sonucu değiştirmez.
     */
    PERMANENTLY_INVALID {
        @Override
        void verify(OrderEvent event, DeliveryAttempt attempt) {

            throw new InvalidOrderEventException(
                    "Geçersiz orderId: " + event.getOrderId()
            );
        }
    },

    /**
     * Her denemede başarısız olur; retry hakkı bitince DLT'ye gider.
     */
    ALWAYS_TEMPORARILY_FAILS {
        @Override
        void verify(OrderEvent event, DeliveryAttempt attempt) {

            throw new TemporaryOrderServiceException(
                    "Servis hâlâ kullanılamıyor"
            );
        }
    },

    /**
     * İlk iki teslimatta başarısız, üçüncüde başarılı.
     */
    RECOVERS_ON_THIRD_ATTEMPT {
        @Override
        void verify(OrderEvent event, DeliveryAttempt attempt) {

            if (attempt.isBefore(SUCCESSFUL_ATTEMPT)) {
                throw new TemporaryOrderServiceException(
                        "Geçici servis hatası"
                );
            }
        }
    },

    /**
     * Sıralama deneyi: CREATED gecikirken PAID ana topic'te ilerler.
     * Non-blocking retry'de partition içi sıralama garantisinin
     * kaybolduğunu gösterir.
     */
    ORDERING_DEMO {
        @Override
        void verify(OrderEvent event, DeliveryAttempt attempt) {

            if (event.isOfType(OrderEventType.CREATED)
                    && attempt.isBefore(SUCCESSFUL_ATTEMPT)) {

                throw new TemporaryOrderServiceException(
                        "CREATED eventi geçici olarak işlenemedi"
                );
            }
        }
    };

    /**
     * Geçici hata üreten senaryoların başarıya döndüğü deneme numarası.
     */
    private static final int SUCCESSFUL_ATTEMPT = 3;

    /**
     * Verilen teslim denemesinde senaryonun ürettiği hatayı fırlatır;
     * senaryo bu denemede başarılıysa sessizce döner.
     */
    abstract void verify(OrderEvent event, DeliveryAttempt attempt);

    static LabScenario forOrderId(String orderId) {

        return switch (orderId.toLowerCase(Locale.ROOT)) {
            case "invalid" -> PERMANENTLY_INVALID;
            case "always-fail" -> ALWAYS_TEMPORARILY_FAILS;
            case "retry" -> RECOVERS_ON_THIRD_ATTEMPT;
            case "ordering-demo" -> ORDERING_DEMO;
            default -> SUCCEEDS_IMMEDIATELY;
        };
    }
}
