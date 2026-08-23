package com.example.kafkalab.configuration;

import org.springframework.context.annotation.Configuration;

@Configuration
public class KafkaErrorConfiguration {

//    @Bean
//    CommonErrorHandler kafkaErrorHandler(
//            KafkaTemplate<String, Object> kafkaTemplate) {
//
//        DeadLetterPublishingRecoverer recoverer =
//                new DeadLetterPublishingRecoverer(kafkaTemplate);
//
//        /*
//         * DLT'ye gönderim başarısızsa kaydı işlenmiş sayma.
//         */
//        recoverer.setFailIfSendResultIsError(true);
//
//        /*
//         * 1 saniye bekle, en fazla 2 retry yap.
//         *
//         * İlk deneme + 2 retry = toplam 3 listener çağrısı.
//         */
//        FixedBackOff backOff = new FixedBackOff(1000L, 2L);
//
//        DefaultErrorHandler errorHandler =
//                new DefaultErrorHandler(recoverer, backOff);
//
//        /*
//         * Bu hata kalıcıdır; retry yapmadan doğrudan DLT'ye gönder.
//         */
//        errorHandler.addNotRetryableExceptions(
//                InvalidOrderEventException.class
//        );
//
//        return errorHandler;
//    }
}