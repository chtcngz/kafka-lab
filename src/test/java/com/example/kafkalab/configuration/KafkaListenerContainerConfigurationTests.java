package com.example.kafkalab.configuration;

import com.example.kafkalab.support.PostgresTestContainerConfiguration;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.context.annotation.Import;
import org.springframework.kafka.config.KafkaListenerEndpointRegistry;
import org.springframework.kafka.listener.ConcurrentMessageListenerContainer;
import org.springframework.kafka.listener.ContainerProperties;
import org.springframework.kafka.listener.MessageListenerContainer;
import org.springframework.test.context.ActiveProfiles;

import java.util.Arrays;
import java.util.Objects;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Ders 5 ve Ders 6'nın laboratuvar varsayımlarını koruyan regresyon testi.
 *
 * `spring.kafka.listener` bloğu yanlışlıkla `spring.kafka.consumer`
 * altına kaydırılırsa Spring Boot bu ayarları sessizce yok sayar ve
 * container varsayılanlara (AckMode.BATCH, concurrency=1) düşer.
 */
@SpringBootTest
@ActiveProfiles("test")
@Import(PostgresTestContainerConfiguration.class)
class KafkaListenerContainerConfigurationTests {

    @Autowired
    private KafkaListenerEndpointRegistry registry;

    @Test
    void anaListenerRecordAckModeVeUcThreadIleCalisir() {

        ConcurrentMessageListenerContainer<?, ?> container =
                mainTopicContainer();

        assertThat(container.getContainerProperties().getAckMode())
                .isEqualTo(ContainerProperties.AckMode.RECORD);

        assertThat(container.getConcurrency())
                .isEqualTo(3);
    }

    private ConcurrentMessageListenerContainer<?, ?> mainTopicContainer() {

        return registry.getListenerContainers().stream()
                .filter(ConcurrentMessageListenerContainer.class::isInstance)
                .map(ConcurrentMessageListenerContainer.class::cast)
                .filter(KafkaListenerContainerConfigurationTests::listensToMainTopic)
                .findFirst()
                .orElseThrow(() -> new AssertionError(
                        "order-events listener container bulunamadı"));
    }

    private static boolean listensToMainTopic(MessageListenerContainer container) {

        String[] topics = container.getContainerProperties().getTopics();

        return topics != null
                && Arrays.stream(topics)
                .filter(Objects::nonNull)
                .anyMatch("order-events"::equals);
    }
}
