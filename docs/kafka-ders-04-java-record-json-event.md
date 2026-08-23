# Ders 4 — Java Record ile JSON Event

> **Not:** Bu ders yazıldığında proje düz paket yapısındaydı (`event`, `exception`, `infrastructure`). Proje o günden sonra hexagonal mimariye taşındı; ders metnindeki paket adları tarihsel olarak korunmuştur. Sınıfların güncel yerleri için [`CLAUDE.md`](../CLAUDE.md) ve README'deki **Proje yapısı** bölümüne bakın.


**Durum:** ✅ Tamamlandı  
**Yeni topic:** `order-events`  
**Event formatı:** JSON

## Dersin hedefi

Şu ilkel mesajdan:

```text
key   = order-1
value = CREATED
```

gerçek bir event sözleşmesine geçiyoruz:

```json
{
  "eventId": "4824b83e-69d3-4f70-aab5-c4a5e582e70e",
  "schemaVersion": 1,
  "eventType": "CREATED",
  "orderId": "order-1",
  "occurredAt": "2026-08-23T12:30:00Z"
}
```

Burada iki farklı kimlik vardır:

```text
Kafka key = orderId → ordering ve partition seçimi
eventId   = UUID    → event kimliği ve duplicate kontrolü
```

---

## 1. Event ve command farkı

Command bir şeyin yapılmasını ister:

```text
CreateOrder
PayOrder
ShipOrder
```

Event gerçekleşmiş ve değiştirilemez bir gerçeği ifade eder:

```text
OrderCreated
PaymentCompleted
OrderShipped
```

Event isimlerinin geçmiş zamanda olması tercih edilir.

```text
Command → “Bunu yap.”
Event   → “Bu gerçekleşti.”
```

---

## 2. Event tipini oluştur

`event/OrderEventType.java`:

```java
package com.example.kafkalab.event;

public enum OrderEventType {
    CREATED,
    PAID,
    SHIPPED,
    CANCELLED
}
```

Enum kullanmanın faydaları:

- Yazım hatalarını azaltır.
- Desteklenen event tiplerini görünür yapar.
- Controller'a geçersiz değer gönderildiğinde Spring `400 Bad Request` üretebilir.

Ancak enum'a yeni değer eklemek her zaman geriye uyumlu değildir. Eski consumer yeni enum değerini tanımıyor veya `switch` içinde işlemiyorsa hata oluşabilir.

---

## 3. Event record'unu oluştur

`event/OrderEvent.java`:

```java
package com.example.kafkalab.event;

import java.time.Instant;
import java.util.UUID;

public record OrderEvent(
        UUID eventId,
        int schemaVersion,
        OrderEventType eventType,
        String orderId,
        Instant occurredAt
) {
}
```

Alanların anlamı:

| Alan | Amaç |
|---|---|
| `eventId` | Her event için benzersiz kimlik |
| `schemaVersion` | Event sözleşmesinin sürümü |
| `eventType` | Gerçekleşen olay |
| `orderId` | Event'in ait olduğu sipariş |
| `occurredAt` | Olayın gerçekleştiği zaman |

### Neden `Instant`?

```java
Instant.now()
```

UTC tabanlı kesin bir zamanı temsil eder. JSON'da genellikle ISO-8601 biçiminde görünür:

```text
2026-08-23T12:30:00Z
```

Dağıtık sistemlerde local timezone içeren belirsiz zaman değerleri yerine UTC timestamp kullanmak daha güvenlidir.

---

## 4. Neden yeni topic kullanıyoruz?

Eski `orders` topic'inde String mesajlar bulunuyor:

```text
CREATED
PAID
```

Yeni consumer ise JSON bekleyecek:

```json
{"eventId":"...","eventType":"CREATED"}
```

Aynı topic'teki eski String kayıtları JSON consumer okumaya çalışırsa deserialization hatası oluşabilir.

Bu nedenle yeni topic:

```text
order-events
```

Bu aynı zamanda wire format değişikliğinin topic migration gerektirebileceğini gösterir.

---

## 5. Yeni topic bean'i

`KafkaTopicConfiguration.java`:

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
}
```

---

## 6. JSON serializer ve deserializer

`application.yml`:

```yaml
spring:
  application:
    name: kafka-lab

  kafka:
    bootstrap-servers: localhost:9092

    producer:
      client-id: order-api
      acks: all

      key-serializer: org.apache.kafka.common.serialization.StringSerializer
      value-serializer: org.springframework.kafka.support.serializer.JacksonJsonSerializer

      properties:
        "[spring.json.add.type.headers]": false

        "[enable.idempotence]": true
        "[max.in.flight.requests.per.connection]": 5

        "[linger.ms]": 10
        "[batch.size]": 32768
        "[compression.type]": zstd

        "[request.timeout.ms]": 5000
        "[delivery.timeout.ms]": 15000
        "[max.block.ms]": 10000

    consumer:
      group-id: order-service
      auto-offset-reset: earliest
      enable-auto-commit: false

      key-deserializer: org.apache.kafka.common.serialization.StringDeserializer
      value-deserializer: org.springframework.kafka.support.serializer.JacksonJsonDeserializer

      properties:
        "[spring.json.use.type.headers]": false
        "[spring.json.value.default.type]": com.example.kafkalab.event.OrderEvent
        "[spring.json.trusted.packages]": com.example.kafkalab.event
```

Spring Kafka 4.1'de Jackson 3 tabanlı sınıflar:

```java
JacksonJsonSerializer
JacksonJsonDeserializer
```

---

## 7. Type header'ı neden kapattık?

Spring serializer varsayılan olarak Kafka header içine Java sınıf adını koyabilir:

```text
__TypeId__ = com.example.kafkalab.event.OrderEvent
```

Bu tek uygulama içinde kolaylık sağlar ancak servisleri Java package adına bağlayabilir:

```text
Producer: com.company.order.OrderEvent
Consumer: com.company.notification.OrderEvent
```

Consumer Java dışında yazılmış da olabilir:

```text
Java producer
Go consumer
.NET consumer
Python consumer
```

Bu nedenle:

```yaml
"[spring.json.add.type.headers]": false
"[spring.json.use.type.headers]": false
```

dedik ve consumer'a hedef tipi açıkça verdik:

```yaml
"[spring.json.value.default.type]": com.example.kafkalab.event.OrderEvent
```

Paket adı projede farklıysa tam sınıf yolu değiştirilmelidir.

### Trusted packages

```yaml
"[spring.json.trusted.packages]": com.example.kafkalab.event
```

Deserializer'ın hangi Java package'larındaki tipleri güvenilir kabul edeceğini sınırlar. Öğrenme aşamasında `*` yazmak kolay görünse de production'da gerekli package'larla sınırlamak daha güvenlidir.

---

## 8. Producer'ı güncelle

Template tipi:

```java
private final KafkaTemplate<String, OrderEvent> kafkaTemplate;
```

`OrderEventController.java`:

```java
package com.example.kafkalab.infrastructure;

import java.time.Instant;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;

import com.example.kafkalab.event.OrderEvent;
import com.example.kafkalab.event.OrderEventType;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;

@RestController
@RequestMapping("/orders")
public class OrderEventController {

    private static final Logger log =
            LoggerFactory.getLogger(OrderEventController.class);

    private final KafkaTemplate<String, OrderEvent> kafkaTemplate;

    public OrderEventController(
            KafkaTemplate<String, OrderEvent> kafkaTemplate) {
        this.kafkaTemplate = kafkaTemplate;
    }

    @PostMapping("/{orderId}/events")
    public CompletableFuture<ResponseEntity<PublishResponse>> publish(
            @PathVariable String orderId,
            @RequestParam OrderEventType type) {

        OrderEvent event = new OrderEvent(
                UUID.randomUUID(),
                1,
                type,
                orderId,
                Instant.now()
        );

        return kafkaTemplate
                .send("order-events", orderId, event)
                .handle((result, error) -> {

                    if (error != null) {
                        Throwable cause = unwrap(error);

                        log.error(
                                "Event gönderilemedi. eventId={}, orderId={}",
                                event.eventId(),
                                orderId,
                                cause
                        );

                        return ResponseEntity
                                .status(HttpStatus.SERVICE_UNAVAILABLE)
                                .body(new PublishResponse(
                                        false,
                                        "KAFKA_PUBLISH_FAILED",
                                        "Sipariş eventi gönderilemedi.",
                                        event.eventId(),
                                        null,
                                        null,
                                        null
                                ));
                    }

                    var metadata = result.getRecordMetadata();

                    return ResponseEntity.ok(
                            new PublishResponse(
                                    true,
                                    "EVENT_PUBLISHED",
                                    "Sipariş eventi gönderildi.",
                                    event.eventId(),
                                    metadata.topic(),
                                    metadata.partition(),
                                    metadata.offset()
                            )
                    );
                });
    }

    private static Throwable unwrap(Throwable error) {
        if (error instanceof CompletionException
                && error.getCause() != null) {
            return error.getCause();
        }

        return error;
    }
}
```

`PublishResponse.java`:

```java
package com.example.kafkalab.infrastructure;

import java.util.UUID;

public record PublishResponse(
        boolean success,
        String code,
        String message,
        UUID eventId,
        String topic,
        Integer partition,
        Long offset
) {
}
```

HTTP response'a `eventId` eklemek operasyonel takip açısından önemlidir. Log, trace, DLT ve veritabanı kayıtları aynı kimlik üzerinden ilişkilendirilebilir.

---

## 9. Consumer'ı güncelle

`OrderEventConsumer.java`:

```java
package com.example.kafkalab.infrastructure;

import com.example.kafkalab.event.OrderEvent;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;

@Component
public class OrderEventConsumer {

    @KafkaListener(topics = "order-events")
    public void consume(
            ConsumerRecord<String, OrderEvent> record) {

        OrderEvent event = record.value();

        System.out.printf(
                """
                Event alındı:
                  topic=%s
                  partition=%d
                  offset=%d
                  key=%s
                  eventId=%s
                  eventType=%s
                  occurredAt=%s
                %n""",
                record.topic(),
                record.partition(),
                record.offset(),
                record.key(),
                event.eventId(),
                event.eventType(),
                event.occurredAt()
        );
    }
}
```

---

## 10. Çalıştır ve test et

```powershell
.\mvnw.cmd spring-boot:run
```

Event gönder:

```powershell
Invoke-RestMethod -Method Post `
  -Uri "http://localhost:8080/orders/order-1/events?type=CREATED"

Invoke-RestMethod -Method Post `
  -Uri "http://localhost:8080/orders/order-1/events?type=PAID"

Invoke-RestMethod -Method Post `
  -Uri "http://localhost:8080/orders/order-2/events?type=CREATED"
```

Geçersiz enum:

```powershell
Invoke-RestMethod -Method Post `
  -Uri "http://localhost:8080/orders/order-1/events?type=INVALID"
```

Spring beklenen enum değerine çeviremediği için:

```text
400 Bad Request
```

döndürür.

---

## 11. Kafka'daki ham JSON'u görmek

```powershell
docker exec -it kafka-lab `
  /opt/kafka/bin/kafka-console-consumer.sh `
  --bootstrap-server localhost:9092 `
  --topic order-events `
  --from-beginning `
  --property print.key=true `
  --property print.partition=true `
  --property print.offset=true `
  --property print.headers=true
```

Örnek value:

```json
{"eventId":"4824b83e-69d3-4f70-aab5-c4a5e582e70e","schemaVersion":1,"eventType":"CREATED","orderId":"order-1","occurredAt":"2026-08-23T12:30:00Z"}
```

Type header kapalı olduğu için Java sınıf adına ait `__TypeId__` header'ı bulunmamalıdır.

---

## 12. Event sözleşmesini değiştirmek

Yeni alan eklediğimizi düşünelim:

```java
public record OrderEvent(
        UUID eventId,
        int schemaVersion,
        OrderEventType eventType,
        String orderId,
        Instant occurredAt,
        String source
) {
}
```

V2 JSON:

```json
{
  "eventId": "4824b83e-69d3-4f70-aab5-c4a5e582e70e",
  "schemaVersion": 2,
  "eventType": "CREATED",
  "orderId": "order-1",
  "occurredAt": "2026-08-23T12:30:00Z",
  "source": "mobile-app"
}
```

Eski consumer bilinmeyen `source` alanını yok sayıyorsa bu değişiklik geriye uyumlu olabilir.

### Genellikle güvenli değişiklikler

- Yeni, opsiyonel alan eklemek
- Consumer'ın bilinmeyen alanları yok sayması
- Alan anlamını değiştirmeden açıklama eklemek
- Eski producer'lardan gelen eksik alanlara varsayılan uygulamak

### Tehlikeli değişiklikler

- Alan silmek
- Alan ismini değiştirmek
- Veri tipini değiştirmek
- Alanın semantik anlamını değiştirmek
- Enum'a eski consumer'ın işleyemeyeceği değer eklemek
- Zorunlu ve varsayılanı olmayan alan eklemek

Tehlikeli örnek:

```text
amount: "125.50" → String
amount: 125.50   → Number
```

JSON görsel olarak benzer olsa bile consumer'ın beklediği tip değişmiştir.

---

## 13. `schemaVersion` ne sağlar?

`schemaVersion`, event'in hangi uygulama sözleşmesiyle üretildiğini belirtir:

```java
if (event.schemaVersion() == 1) {
    // V1 işle
} else if (event.schemaVersion() == 2) {
    // V2 işle
}
```

Ancak `schemaVersion` şunları tek başına sağlamaz:

- Merkezi uyumluluk kontrolü
- Producer build sırasında compatibility doğrulaması
- Şema kimliği
- Şema sahipliği ve governance
- Çok dilde otomatik code generation

Çok servisli yapılarda Avro, Protobuf veya JSON Schema ile Schema Registry yaklaşımı gerekir.

---

## 14. Bu dersten kalması gerekenler

1. Kafka'ya JSON göndermek tek başına yeterli değildir; uzun ömürlü event sözleşmesi gerekir.
2. Kafka key ve event kimliği farklı sorumluluklara sahiptir.
3. Java type header kolaylık sağlar fakat servisleri package adına bağlayabilir.
4. Wire format değiştiğinde eski kayıtların deserialization davranışı düşünülmelidir.
5. Event sözleşmesi geriye uyumlu biçimde geliştirilmelidir.
6. `schemaVersion`, Schema Registry değildir.

## Tamamlanma kontrolü

- [x] `OrderEventType` enum'u oluşturuldu.
- [x] `OrderEvent` record'u oluşturuldu.
- [x] `order-events` topic'i üç partition ile oluşturuldu.
- [x] JSON serializer/deserializer yapılandırıldı.
- [x] Type header kapatıldı ve varsayılan consumer tipi belirtildi.
- [x] Producer ve consumer `OrderEvent` kullanacak biçimde güncellendi.
- [x] Ham JSON console consumer ile görüldü.
- [x] Sözleşme değişikliği riskleri incelendi.

## Kaynak

- [Spring Kafka — Serialization, Deserialization and Message Conversion](https://docs.spring.io/spring-kafka/reference/kafka/serdes.html)

