package com.example.kafkalab;

import com.example.kafkalab.support.PostgresTestContainerConfiguration;
import org.junit.jupiter.api.Test;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.context.annotation.Import;
import org.springframework.test.context.ActiveProfiles;

/**
 * Context'in ayağa kalktığını doğrular.
 *
 * <p>Ders 9'dan itibaren bağlam bir veritabanı ister: Liquibase
 * changelog'unu uygular ve Hibernate {@code ddl-auto=validate} ile
 * entity'leri şemaya karşı doğrular. Entity ile changelog ayrışırsa bu
 * test kırılır. Çalışan bir Docker gerekir; broker gerekmez.
 */
@SpringBootTest
@ActiveProfiles("test")
@Import(PostgresTestContainerConfiguration.class)
class KafkaLabApplicationTests {

	@Test
	void contextLoads() {
	}

}
