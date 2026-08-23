package com.example.kafkalab.support;

import org.springframework.boot.test.context.TestConfiguration;
import org.springframework.boot.testcontainers.service.connection.ServiceConnection;
import org.springframework.context.annotation.Bean;
import org.testcontainers.postgresql.PostgreSQLContainer;

/**
 * Testlerin gerçek PostgreSQL'e karşı koşmasını sağlar (Ders 9).
 *
 * <p>H2 ya da başka bir gömülü veritabanı bilerek kullanılmaz: tip
 * davranışları, kısıt hataları ve {@code TIMESTAMP WITH TIME ZONE}
 * semantiği üretimdekinden farklı olur ve gerçek hataları gizler.
 *
 * <p>{@code @ServiceConnection}, container'ın adresini ve kimlik
 * bilgilerini {@code spring.datasource.*} ayarlarının üzerine yazar;
 * test dosyalarında elle JDBC URL tanımlanmaz.
 *
 * <p>Bu yapılandırmayı kullanan testler <b>çalışan bir Docker</b> ister.
 * Broker gerekmez; Kafka listener'ları {@code test} profilinde
 * başlatılmaz.
 */
@TestConfiguration(proxyBeanMethods = false)
public class PostgresTestContainerConfiguration {

    /**
     * Compose dosyasındaki sürümle aynı kalmalıdır; testin doğruladığı
     * şema ile geliştirme ortamındaki şema aynı motorda çalışsın.
     */
    private static final String IMAGE = "postgres:18-alpine";

    @Bean
    @ServiceConnection
    PostgreSQLContainer postgresContainer() {

        return new PostgreSQLContainer(IMAGE);
    }
}
