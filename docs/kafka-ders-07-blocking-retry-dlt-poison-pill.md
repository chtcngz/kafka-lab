# Ders 7 — Blocking Retry, DLT ve Poison Pill

> **Not:** Bu ders yazıldığında proje düz paket yapısındaydı (`event`, `exception`, `infrastructure`). Proje o günden sonra hexagonal mimariye taşındı; ders metnindeki paket adları tarihsel olarak korunmuştur. Sınıfların güncel yerleri için [`CLAUDE.md`](../CLAUDE.md) ve README'deki **Proje yapısı** bölümüne bakın.


Bu derste consumer işlemesi başarısız olduğunda aynı partition üzerinde kontrollü yeniden deneme yapmayı, kalıcı hataları Dead Letter Topic'e taşımayı ve bozuk JSON kayıtlarının partition'ı kilitlemesini önlemeyi ele alıyoruz.

## 1. Hataları önce sınıflandır

Her hatayı tekrar denemek doğru değildir.

| Hata türü | Örnek | Yaklaşım |
|---|---|---|
| Geçici | HTTP `503`, bağlantı zaman aşımı, kısa süreli DB kesintisi | Sınırlı retry |
| Kalıcı iş kuralı | Geçersiz durum geçişi, desteklenmeyen değer | Retry yapmadan DLT |
| Poison pill | Bozuk JSON, uyumsuz veri tipi | Deserialization hatasını yakala, DLT |
| Programlama hatası | `NullPointerException`, beklenmeyen invariant ihlali | Kontrollü durdurma veya DLT; otomatik sonsuz retry yapma |

Kalıcı bir hatayı tekrar tekrar denemek sonucu değiştirmez; yalnızca partition'ı bekletir ve lag'i artırır.

Örnek exception sınıfları:

```java
package com.example.kafkalab.exception;

public class InvalidOrderEventException extends RuntimeException {

    public InvalidOrderEventException(String message) {
        super(message);
    }
}
```

```java
package com.example.kafkalab.exception;

public class TemporaryOrderServiceException extends RuntimeException {

    public TemporaryOrderServiceException(String message) {
        super(message);
    }
}
```

## 2. Blocking retry nedir?

Blocking retry sırasında consumer aynı kayıt üzerinde bekler ve yeniden deneme yapar. Başarısız kayıt tamamlanmadan aynı partition'daki sonraki kayıtların normal işlenmesine geçilmez.

```text
partition-0: event-A, event-B, event-C

event-A başarısız
→ 1 saniye bekle
→ event-A retry
→ 1 saniye bekle
→ event-A retry
→ başarı veya DLT
→ event-B
```

Avantajı, aynı partition içindeki sıralamanın korunmasının kolay olmasıdır. Dezavantajı, bekleme süresince partition'ın ilerleyememesidir. Bu nedenle blocking retry kısa ve sınırlı gecikmeler için uygundur.

## 3. DLT topic'ini oluştur

Ana topic üç partition'lı olduğu için DLT'yi de üç partition'lı oluşturuyoruz. `DeadLetterPublishingRecoverer` böylece kaydı varsayılan olarak aynı partition numarasına gönderebilir.

```java
package com.example.kafkalab.infrastructure.configuration;

import org.apache.kafka.clients.admin.NewTopic;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.config.TopicBuilder;

@Configuration
public class KafkaTopicConfiguration {

    @Bean
    NewTopic orderEventsTopic() {
        return TopicBuilder.name("order-events")
                .partitions(3)
                .replicas(1)
                .build();
    }

    @Bean
    NewTopic orderEventsDltTopic() {
        return TopicBuilder.name("order-events-dlt")
                .partitions(3)
                .replicas(1)
                .build();
    }
}
```

DLT, hatanın çözüldüğü yer değildir. İnceleme, alarm, düzeltme ve gerektiğinde kontrollü replay için karantina alanıdır.

## 4. `DefaultErrorHandler` yapılandırması

İki retry ve her retry arasında bir saniye bekleme tanımlayalım:

```java
package com.example.kafkalab.infrastructure.configuration;

import com.example.kafkalab.exception.InvalidOrderEventException;
import org.apache.kafka.common.TopicPartition;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.context.annotation.Profile;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.listener.CommonErrorHandler;
import org.springframework.kafka.listener.DeadLetterPublishingRecoverer;
import org.springframework.kafka.listener.DefaultErrorHandler;
import org.springframework.util.backoff.FixedBackOff;

@Configuration(proxyBeanMethods = false)
@Profile("blocking-retry")
public class KafkaErrorConfiguration {

    @Bean
    CommonErrorHandler kafkaErrorHandler(
            KafkaTemplate<String, Object> kafkaTemplate) {

        DeadLetterPublishingRecoverer recoverer =
                new DeadLetterPublishingRecoverer(
                        kafkaTemplate,
                        (record, error) -> new TopicPartition(
                                record.topic() + "-dlt",
                                record.partition()
                        )
                );

        recoverer.setFailIfSendResultIsError(true);

        FixedBackOff backOff = new FixedBackOff(1_000L, 2L);
        DefaultErrorHandler errorHandler =
                new DefaultErrorHandler(recoverer, backOff);

        errorHandler.addNotRetryableExceptions(
                InvalidOrderEventException.class
        );

        return errorHandler;
    }
}
```

`FixedBackOff(1000, 2)` şu anlama gelir:

```text
1 ilk deneme + 2 retry = toplam en fazla 3 listener çağrısı
```

`InvalidOrderEventException` retry edilmez; recoverer hemen devreye girer ve kayıt DLT'ye gönderilir.

`setFailIfSendResultIsError(true)` önemlidir. DLT publish başarısızsa recoverer başarıyla tamamlanmış gibi davranmamalı ve original kayıt sessizce atlanmamalıdır.

## 5. Consumer'da senaryoları üret

Geçici ve kalıcı hataları kontrollü biçimde simüle edelim:

```java
package com.example.kafkalab.infrastructure;

import com.example.kafkalab.exception.InvalidOrderEventException;
import com.example.kafkalab.exception.TemporaryOrderServiceException;
import com.example.kafkalab.event.OrderEvent;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicInteger;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;

@Component
public class OrderEventConsumer {

    private static final Logger log =
            LoggerFactory.getLogger(OrderEventConsumer.class);

    private final ConcurrentHashMap<String, AtomicInteger> attempts =
            new ConcurrentHashMap<>();

    @KafkaListener(topics = "order-events")
    public void consume(ConsumerRecord<String, OrderEvent> record) {
        OrderEvent event = record.value();
        String orderId = event.orderId();

        int attempt = attempts
                .computeIfAbsent(
                        event.eventId().toString(),
                        ignored -> new AtomicInteger()
                )
                .incrementAndGet();

        log.info(
                "orderId={}, partition={}, offset={}, attempt={}",
                orderId,
                record.partition(),
                record.offset(),
                attempt
        );

        if ("invalid".equals(orderId)) {
            throw new InvalidOrderEventException(
                    "Kalıcı iş kuralı hatası"
            );
        }

        if ("retry".equals(orderId) && attempt < 3) {
            throw new TemporaryOrderServiceException(
                    "Geçici servis hatası"
            );
        }

        if ("always-fail".equals(orderId)) {
            throw new TemporaryOrderServiceException(
                    "Tüm denemelerde başarısız"
            );
        }

        attempts.remove(event.eventId().toString());
        log.info("Event başarıyla işlendi: eventId={}", event.eventId());
    }
}
```

Beklenen davranış:

| `orderId` | Sonuç |
|---|---|
| `order-1` | İlk çağrıda başarılı |
| `retry` | İlk iki çağrı başarısız, üçüncü çağrıda başarılı |
| `always-fail` | İlk deneme ve iki retry başarısız, ardından DLT |
| `invalid` | Retry yapılmadan DLT |

Bu sayaç yalnızca laboratuvar içindir. Gerçek retry attempt bilgisi için framework header'ları/logları, gerçek idempotency için kalıcı veri deposu kullanılmalıdır.

## 6. Poison pill neden farklıdır?

Bozuk JSON, `OrderEvent` oluşturulmadan önce deserializer içinde hata verir:

```text
Kafka record
→ value deserializer hata verdi
→ listener hiç çağrılmadı
```

Deserializer doğrudan exception fırlatır ve container hatalı kaydı yönetemezse consumer aynı offset'te takılabilir. `ErrorHandlingDeserializer`, hatayı yakalayarak bilgiyi header'lara koyar ve container error handler'ın kaydı recover etmesine imkân verir.

## 7. `ErrorHandlingDeserializer` ayarları

Normal String key ve JSON value deserializer'larını delegate olarak tanımlayalım:

```yaml
spring:
  kafka:
    consumer:
      group-id: order-service
      enable-auto-commit: false
      auto-offset-reset: earliest

      key-deserializer: org.springframework.kafka.support.serializer.ErrorHandlingDeserializer
      value-deserializer: org.springframework.kafka.support.serializer.ErrorHandlingDeserializer

      properties:
        "[spring.deserializer.key.delegate.class]": org.apache.kafka.common.serialization.StringDeserializer
        "[spring.deserializer.value.delegate.class]": org.springframework.kafka.support.serializer.JacksonJsonDeserializer

        "[spring.json.use.type.headers]": false
        "[spring.json.value.default.type]": com.example.kafkalab.event.OrderEvent
        "[spring.json.trusted.packages]": com.example.kafkalab.event

    listener:
      ack-mode: record
```

Poison pill DLT'ye gönderilirken recoverer'ın elinde deserialize edilmiş `OrderEvent` değil, original ham `byte[]` bulunabilir. Producer'ın hem normal objeyi hem ham byte dizisini serialize edebilmesi gerekir.

## 8. `DelegatingByTypeSerializer` ile karma değer tipleri

Producer factory'yi `Object` değer tipiyle tanımlayalım:

```java
package com.example.kafkalab.infrastructure.configuration;

import java.util.LinkedHashMap;
import java.util.Map;
import org.apache.kafka.common.serialization.ByteArraySerializer;
import org.apache.kafka.common.serialization.Serializer;
import org.springframework.boot.autoconfigure.kafka.KafkaProperties;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.core.DefaultKafkaProducerFactory;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.core.ProducerFactory;
import org.springframework.kafka.support.serializer.DelegatingByTypeSerializer;
import org.springframework.kafka.support.serializer.JacksonJsonSerializer;

@Configuration
public class KafkaProducerConfiguration {

    @Bean
    ProducerFactory<String, Object> producerFactory(
            KafkaProperties kafkaProperties) {

        Map<Class<?>, Serializer<?>> serializers =
                new LinkedHashMap<>();

        serializers.put(byte[].class, new ByteArraySerializer());
        serializers.put(Object.class, new JacksonJsonSerializer<>());

        return new DefaultKafkaProducerFactory<>(
                kafkaProperties.buildProducerProperties(),
                null,
                new DelegatingByTypeSerializer(serializers, true)
        );
    }

    @Bean
    KafkaTemplate<String, Object> kafkaTemplate(
            ProducerFactory<String, Object> producerFactory) {
        return new KafkaTemplate<>(producerFactory);
    }
}
```

Bu template iki kullanım için çalışır:

```text
OrderEvent → Jackson JSON serializer
byte[]     → ByteArraySerializer
```

Controller'ın constructor tipi de bean ile eşleşmelidir:

```java
private final KafkaTemplate<String, Object> kafkaTemplate;

public OrderEventController(
        KafkaTemplate<String, Object> kafkaTemplate) {
    this.kafkaTemplate = kafkaTemplate;
}
```

Spring generic bean eşleştirmesi yaptığı için yalnızca `KafkaTemplate<String, OrderEvent>` bekleyen bir constructor, tanımladığımız `KafkaTemplate<String, Object>` bean'ini uygun aday kabul etmeyebilir. Ayrıca configuration sınıfları ana uygulama package'ının altında olmalı veya açıkça component scan kapsamına alınmalıdır.

## 9. Test senaryoları

Bu dersin laboratuvarı `blocking-retry` profiliyle çalışır. Varsayılan profilde Ders 8'in non-blocking retry akışı devrededir; ikisi aynı anda etkin olamaz.

```powershell
mvn spring-boot:run -D"spring-boot.run.profiles=blocking-retry"
```

Profil açıkken:

- `BlockingRetryOrderEventConsumer` listener'ı devreye girer; bu listener'da `@RetryableTopic` yoktur.
- `KafkaErrorConfiguration` içindeki `DefaultErrorHandler` bean'i oluşur.
- Retry topic'leri oluşturulmaz; yalnızca `order-events` dinlenir.

Bunu `KafkaRetryStrategyProfileTests` testi doğrular.

Başarılı kayıt:

```powershell
Invoke-RestMethod -Method Post `
  -Uri "http://localhost:8080/orders/order-1/events?type=CREATED"
```

İki retry sonrasında başarılı kayıt:

```powershell
Invoke-RestMethod -Method Post `
  -Uri "http://localhost:8080/orders/retry/events?type=CREATED"
```

Retry edilmeden DLT'ye giden kalıcı hata:

```powershell
Invoke-RestMethod -Method Post `
  -Uri "http://localhost:8080/orders/invalid/events?type=CREATED"
```

Bütün retry'ları tüketip DLT'ye giden geçici hata:

```powershell
Invoke-RestMethod -Method Post `
  -Uri "http://localhost:8080/orders/always-fail/events?type=CREATED"
```

Poison pill üretmek için console producer ile bozuk JSON gönder:

```powershell
docker exec -it kafka-lab /opt/kafka/bin/kafka-console-producer.sh `
  --bootstrap-server localhost:9092 `
  --topic order-events `
  --property parse.key=true `
  --property key.separator=:
```

Ardından örneğin şu satırı gir:

```text
broken-order:{not-valid-json
```

DLT'yi gözlemle:

```powershell
docker exec -it kafka-lab /opt/kafka/bin/kafka-console-consumer.sh `
  --bootstrap-server localhost:9092 `
  --topic order-events-dlt `
  --from-beginning `
  --property print.key=true `
  --property print.partition=true `
  --property print.offset=true `
  --property print.headers=true
```

DLT record header'larında original topic/partition/offset ve exception bilgileri bulunabilir; bunlar operasyonel inceleme için değerlidir.

## 10. Commit ve recovery davranışı

Akış genel olarak şöyledir:

```text
listener başarısız
→ retry'lar tamamlanır
→ recoverer DLT'ye başarıyla gönderir
→ hata recovered kabul edilir
→ consumer ilerleyebilir
```

DLT publish de başarısızsa original offset'in başarılı kabul edilmemesi gerekir. Aksi hâlde hem ana akışta ilerlenir hem de hatalı kayıt DLT'de bulunmaz.

## 11. Ne zaman blocking retry seçilir?

Blocking retry uygundur:

- Hata kısa sürede düzelebiliyorsa
- Bekleme süresi kısa ve retry sayısı sınırlıysa
- Aynı partition içindeki ordering önemliyse
- Partition'ın kısa süre durması kabul edilebiliyorsa

Uygun değildir:

- Dakikalar veya saatler süren gecikme gerekiyorsa
- Çok sayıda başarısız kayıt partition'ları uzun süre kilitleyecekse
- Yüksek throughput altında bekleyen consumer thread'leri kaynak tüketiyorsa

Uzun gecikmeler için retry topic tabanlı non-blocking retry daha uygun olabilir; ancak bu yaklaşım aynı key için ordering'i bozabilir.

## Kontrol listesi

- [x] Geçici, kalıcı ve deserialization hatalarını ayırabiliyorum.
- [x] `FixedBackOff(1000, 2)` ayarının toplam üç deneme olduğunu biliyorum.
- [x] Retry edilmeyecek exception sınıflarını tanımlayabiliyorum.
- [x] DLT publish başarısızlığının neden görünür olması gerektiğini biliyorum.
- [x] `ErrorHandlingDeserializer` ile poison pill'i container'a taşıyabiliyorum.
- [x] `DelegatingByTypeSerializer` ile `OrderEvent` ve `byte[]` değerlerini gönderebiliyorum.
- [x] Blocking retry'nin ordering avantajını ve head-of-line blocking maliyetini açıklayabiliyorum.
- [ ] Aynı senaryoları Ders 8'in non-blocking profiliyle çalıştırıp logları karşılaştırdım.

## Kaynaklar

- [Spring Kafka — Handling Exceptions](https://docs.spring.io/spring-kafka/reference/kafka/annotation-error-handling.html)
- [Spring Kafka — Serialization, Deserialization and Message Conversion](https://docs.spring.io/spring-kafka/reference/kafka/serdes.html)
