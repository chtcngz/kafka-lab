package com.example.kafkalab.adapter.out.persistence;

import com.example.kafkalab.domain.model.ConsumerName;
import jakarta.persistence.Column;
import jakarta.persistence.Embeddable;
import lombok.AccessLevel;
import lombok.EqualsAndHashCode;
import lombok.Getter;
import lombok.NoArgsConstructor;

import java.io.Serializable;
import java.util.UUID;

/**
 * {@code (event_id, consumer_name)} bileşik anahtarı.
 *
 * <p>Hem inbox tablosu hem teslim sayacı aynı anahtarı kullanır: "bu
 * event, bu tüketici için". Anahtarın tek bir yerde tanımlanması iki
 * tablonun sessizce ayrışmasını engeller.
 *
 * <p>JPA gereği sınıf {@code final} değildir ve argümansız bir kurucusu
 * vardır; kurucu {@code protected}'tir, yaratım statik fabrikayla yapılır.
 */
@Embeddable
@Getter
@EqualsAndHashCode
@NoArgsConstructor(access = AccessLevel.PROTECTED)
public class EventConsumerKey implements Serializable {

    @Column(name = "event_id", nullable = false, updatable = false)
    private UUID eventId;

    @Column(name = "consumer_name", nullable = false, updatable = false,
            length = 100)
    private String consumerName;

    private EventConsumerKey(UUID eventId, String consumerName) {

        this.eventId = eventId;
        this.consumerName = consumerName;
    }

    static EventConsumerKey of(UUID eventId, ConsumerName consumerName) {

        return new EventConsumerKey(eventId, consumerName.getValue());
    }
}
