package com.example.kafkalab.infrastructure.configuration;

import com.example.kafkalab.infrastructure.messaging.OrderEventTopics;
import com.example.kafkalab.domain.exception.InvalidOrderEventException;
import org.apache.kafka.common.TopicPartition;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.context.annotation.Profile;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.listener.CommonErrorHandler;
import org.springframework.kafka.listener.DeadLetterPublishingRecoverer;
import org.springframework.kafka.listener.DefaultErrorHandler;
import org.springframework.util.backoff.FixedBackOff;

/**
 * Ders 7 — blocking retry laboratuvarı.
 *
 * <p>Yalnızca {@code blocking-retry} profili aktifken devreye girer:
 *
 * <pre>
 * mvn spring-boot:run -Dspring-boot.run.profiles=blocking-retry
 * </pre>
 *
 * <p>Aynı profilde {@link KafkaRetryConfiguration} devre dışı kalır; böylece
 * non-blocking retry altyapısı kurulmaz ve consumer'daki
 * {@code @RetryableTopic} annotation'ı etkisiz olur. Varsayılan profilde ise
 * tam tersi geçerlidir ve Ders 8 (non-blocking retry) akışı çalışır.
 */
@Configuration(proxyBeanMethods = false)
@Profile("blocking-retry")
public class KafkaErrorConfiguration {

    @Bean
    CommonErrorHandler kafkaErrorHandler(
            KafkaTemplate<String, Object> kafkaTemplate) {

        /*
         * Varsayılan çözümleyici "<topic>.DLT" üretir. Laboratuvar topic'i
         * "order-events-dlt" olduğu için hedefi açıkça belirliyoruz.
         * Partition numarası korunur; DLT ana topic ile aynı partition
         * sayısına sahip olmalıdır.
         */
        DeadLetterPublishingRecoverer recoverer =
                new DeadLetterPublishingRecoverer(
                        kafkaTemplate,
                        (record, error) -> new TopicPartition(
                                record.topic() + OrderEventTopics.DLT_SUFFIX,
                                record.partition()
                        )
                );

        /*
         * DLT'ye gönderim başarısızsa kaydı işlenmiş sayma.
         * Aksi hâlde kayıt sessizce kaybolur.
         */
        recoverer.setFailIfSendResultIsError(true);

        /*
         * 1 saniye bekle, en fazla 2 retry yap.
         * İlk deneme + 2 retry = toplam 3 listener çağrısı.
         */
        FixedBackOff backOff = new FixedBackOff(1_000L, 2L);

        DefaultErrorHandler errorHandler =
                new DefaultErrorHandler(recoverer, backOff);

        /*
         * Bu hata kalıcıdır; retry yapmadan doğrudan DLT'ye gönder.
         * Mesajı domain modeline çeviremediğimiz durumlar da (bozuk
         * sözleşme) bu tiple raporlanır.
         */
        errorHandler.addNotRetryableExceptions(
                InvalidOrderEventException.class
        );

        return errorHandler;
    }
}
