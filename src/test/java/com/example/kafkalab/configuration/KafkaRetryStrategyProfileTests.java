package com.example.kafkalab.configuration;

import com.example.kafkalab.support.PostgresTestContainerConfiguration;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.context.ApplicationContext;
import org.springframework.context.annotation.Import;
import org.springframework.kafka.config.KafkaListenerEndpointRegistry;
import org.springframework.kafka.listener.CommonErrorHandler;
import org.springframework.kafka.listener.MessageListenerContainer;
import org.springframework.test.context.ActiveProfiles;

import java.util.Arrays;
import java.util.List;
import java.util.Objects;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Ders 7 ve Ders 8 laboratuvarlarının aynı kod tabanında yan yana
 * çalışabildiğini doğrular.
 */
class KafkaRetryStrategyProfileTests {

    private static List<String> subscribedTopics(
            KafkaListenerEndpointRegistry registry) {

        return registry.getListenerContainers().stream()
                .map(MessageListenerContainer::getContainerProperties)
                .map(properties -> properties.getTopics())
                .filter(Objects::nonNull)
                .flatMap(Arrays::stream)
                .sorted()
                .toList();
    }

    @Nested
    @SpringBootTest
    @ActiveProfiles("test")
    @Import(PostgresTestContainerConfiguration.class)
    class VarsayilanProfil {

        @Autowired
        private KafkaListenerEndpointRegistry registry;

        @Autowired
        private ApplicationContext context;

        @Test
        void nonBlockingRetryTopicleriOlusur() {

            assertThat(subscribedTopics(registry)).containsExactly(
                    "order-events",
                    "order-events-dlt",
                    "order-events-retry-2000",
                    "order-events-retry-4000",
                    "order-events-retry-8000"
            );
        }

        @Test
        void blockingRetryErrorHandlerDevredeDegildir() {

            assertThat(context.getBeanNamesForType(CommonErrorHandler.class))
                    .doesNotContain("kafkaErrorHandler");
        }
    }

    @Nested
    @SpringBootTest
    @ActiveProfiles({"test", "blocking-retry"})
    @Import(PostgresTestContainerConfiguration.class)
    class BlockingRetryProfili {

        @Autowired
        private KafkaListenerEndpointRegistry registry;

        @Autowired
        private ApplicationContext context;

        @Test
        void yalnizAnaTopicDinlenir() {

            assertThat(subscribedTopics(registry))
                    .containsExactly("order-events");
        }

        @Test
        void blockingRetryErrorHandlerDevrededir() {

            assertThat(context.getBeanNamesForType(CommonErrorHandler.class))
                    .contains("kafkaErrorHandler");
        }
    }
}
