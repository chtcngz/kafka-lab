package com.example.kafkalab.infrastructure.messaging;

import lombok.AccessLevel;
import lombok.NoArgsConstructor;

/**
 * Laboratuvarın Kafka topic ve consumer group adları.
 *
 * <p>Adların tek bir yerde durması, listener ile topic tanımının sessizce
 * ayrışmasını engeller. Annotation'larda kullanılabilmeleri için hepsi
 * derleme zamanı sabitidir.
 */
@NoArgsConstructor(access = AccessLevel.PRIVATE)
public final class OrderEventTopics {

    /**
     * Ana topic.
     */
    public static final String MAIN = "order-events";

    /**
     * Dead letter topic ekidir; {@code <topic>-dlt}.
     */
    public static final String DLT_SUFFIX = "-dlt";

    /**
     * Ana topic'in dead letter topic'i. Ana topic ile aynı partition
     * sayısına sahip olmalıdır.
     */
    public static final String DLT = MAIN + DLT_SUFFIX;

    /**
     * Consumer group; Ders 5 ve Ders 6 laboratuvarları bu adı kullanır.
     */
    public static final String CONSUMER_GROUP = "order-service";

    /**
     * Ana topic, retry topic'leri ve DLT'nin partition sayısı.
     *
     * <p>Annotation attribute'ları yalnızca sabit ifade alabildiği için
     * {@code String}; {@code TopicBuilder} çağrıları sayısal karşılığı
     * olan {@link #PARTITION_COUNT} değerini kullanır.
     */
    public static final String PARTITIONS = "3";

    public static final int PARTITION_COUNT = 3;

    /**
     * Tek node'lu geliştirme kümesinde replikasyon faktörü. Üretimde
     * en az 3 olmalıdır.
     */
    public static final String REPLICATION_FACTOR = "1";

    public static final int REPLICA_COUNT = 1;
}
