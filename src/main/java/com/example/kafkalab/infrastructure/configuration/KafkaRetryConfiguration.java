package com.example.kafkalab.infrastructure.configuration;

import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.context.annotation.Profile;
import org.springframework.kafka.annotation.EnableKafkaRetryTopic;
import org.springframework.kafka.retrytopic.RetryTopicSchedulerWrapper;
import org.springframework.scheduling.concurrent.ThreadPoolTaskScheduler;

/**
 * Ders 8 — non-blocking retry laboratuvarı (varsayılan davranış).
 *
 * <p>{@code @EnableKafkaRetryTopic} retry topic altyapısını kurar;
 * bu altyapı olmadan consumer'daki {@code @RetryableTopic} annotation'ı
 * dikkate alınmaz. Ders 7'ye (blocking retry) dönmek için
 * {@code blocking-retry} profili ile başlatın.
 *
 * <p>Retry topic'lerinin gecikmeli teslimi bir scheduler gerektirir;
 * uygulama bağlamında uygun bir bean yoksa başlangıç hata verir.
 */
@Configuration(proxyBeanMethods = false)
@Profile("!blocking-retry")
@EnableKafkaRetryTopic
public class KafkaRetryConfiguration {

    @Bean
    RetryTopicSchedulerWrapper retryTopicSchedulerWrapper() {

        ThreadPoolTaskScheduler scheduler = new ThreadPoolTaskScheduler();

        scheduler.setPoolSize(2);
        scheduler.setThreadNamePrefix("kafka-retry-");
        scheduler.setWaitForTasksToCompleteOnShutdown(true);
        scheduler.setAwaitTerminationSeconds(10);

        return new RetryTopicSchedulerWrapper(scheduler);
    }
}
