# Ders 2 — Spring Boot ile String Producer ve Consumer

> **Not:** Bu ders yazıldığında proje düz paket yapısındaydı (`event`, `exception`, `infrastructure`). Proje o günden sonra hexagonal mimariye taşındı; ders metnindeki paket adları tarihsel olarak korunmuştur. Sınıfların güncel yerleri için [`CLAUDE.md`](../CLAUDE.md) ve README'deki **Proje yapısı** bölümüne bakın.


**Durum:** ✅ Tamamlandı  
**Topic:** `orders`  
**Consumer group:** `order-service`

## Dersin hedefi

Bu derste CLI yerine gerçek bir Spring Boot uygulaması üzerinden Kafka'ya mesaj gönderip okuyacağız.

İlk mesaj sözleşmemiz bilinçli olarak basit olacak:

```text
key   = orderId
value = event type
```

Örnek:

```text
key   = order-1
value = CREATED
```

Bu basit yapı Ders 4'te Java record tabanlı JSON event sözleşmesine dönüştürülecektir.

---

## 1. Uygulamanın akışı

```text
HTTP POST
    ↓
OrderEventController
    ↓
KafkaTemplate<String, String>
    ↓
orders topic
    ↓
OrderEventConsumer
```

Producer ve consumer aynı Spring Boot uygulamasında bulunabilir. Gerçek sistemde bunlar farklı servisler de olabilir.

---

## 2. Gerekli bağımlılıklar

`pom.xml` içinde web ve Kafka bağımlılıkları:

```xml
<dependency>
    <groupId>org.springframework.boot</groupId>
    <artifactId>spring-boot-starter-web</artifactId>
</dependency>

<dependency>
    <groupId>org.springframework.kafka</groupId>
    <artifactId>spring-kafka</artifactId>
</dependency>
```

Spring Boot kullanılan sürüme uygun Spring Kafka sürümünü dependency management üzerinden yönetir.

---

## 3. Temel Kafka yapılandırması

`application.yml`:

```yaml
spring:
  application:
    name: kafka-lab

  kafka:
    bootstrap-servers: localhost:9092

    producer:
      key-serializer: org.apache.kafka.common.serialization.StringSerializer
      value-serializer: org.apache.kafka.common.serialization.StringSerializer

    consumer:
      group-id: order-service
      auto-offset-reset: earliest
      key-deserializer: org.apache.kafka.common.serialization.StringDeserializer
      value-deserializer: org.apache.kafka.common.serialization.StringDeserializer
```

### `bootstrap-servers`

Spring Boot host makinede çalıştığı için:

```text
localhost:9092
```

Aynı Compose ağı içinde container olarak çalışsaydı:

```text
kafka:29092
```

### Serializer ve deserializer

Producer Java değerlerini Kafka'daki `byte[]` kayıtlarına çevirir:

```text
StringSerializer
```

Consumer Kafka'daki `byte[]` kayıtlarını Java değerlerine çevirir:

```text
StringDeserializer
```

Producer ve consumer'ın wire format üzerinde anlaşması gerekir.

---

## 4. Topic'i uygulama başlangıcında oluşturmak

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
    NewTopic ordersTopic() {
        return TopicBuilder.name("orders")
                .partitions(3)
                .replicas(1)
                .build();
    }
}
```

Spring Boot Kafka admin altyapısı bean'i görür ve topic yoksa oluşturur. Topic zaten varsa tekrar oluşturulmaz.

Tek broker kullandığımız için:

```java
.replicas(1)
```

Production ortamında replication factor ayrıca tasarlanmalıdır.

---

## 5. İlk producer endpoint'i

`OrderEventController.java`:

```java
package com.example.kafkalab.infrastructure;

import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;

@RestController
@RequestMapping("/orders")
public class OrderEventController {

    private final KafkaTemplate<String, String> kafkaTemplate;

    public OrderEventController(
            KafkaTemplate<String, String> kafkaTemplate) {
        this.kafkaTemplate = kafkaTemplate;
    }

    @PostMapping("/{orderId}/events")
    public PublishResult publish(
            @PathVariable String orderId,
            @RequestParam String type) {

        kafkaTemplate.send("orders", orderId, type);

        return new PublishResult(
                orderId,
                type,
                "Event gönderim için Kafka producer'a verildi."
        );
    }
}
```

`PublishResult.java`:

```java
package com.example.kafkalab.infrastructure;

public record PublishResult(
        String orderId,
        String eventType,
        String message
) {
}
```

Gönderim:

```java
kafkaTemplate.send("orders", orderId, type);
```

Parametreler:

```text
topic = orders
key   = orderId
value = type
```

Örneğin:

```text
topic = orders
key   = order-1
value = CREATED
```

---

## 6. Neden `orderId` key oldu?

Şu eventlerin aynı partition'a gitmesini istiyoruz:

```text
order-1 CREATED
order-1 PAID
order-1 SHIPPED
```

Producer çağrısı:

```java
kafkaTemplate.send("orders", orderId, type);
```

Key belirtilmezse:

```java
kafkaTemplate.send("orders", type);
```

aynı siparişin eventleri için partition ordering tasarımımızı kaybederiz.

---

## 7. İlk consumer

`OrderEventConsumer.java`:

```java
package com.example.kafkalab.infrastructure;

import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;

@Component
public class OrderEventConsumer {

    @KafkaListener(topics = "orders")
    public void consume(ConsumerRecord<String, String> record) {

        System.out.printf(
                "topic=%s partition=%d offset=%d key=%s value=%s%n",
                record.topic(),
                record.partition(),
                record.offset(),
                record.key(),
                record.value()
        );
    }
}
```

Consumer group `application.yml` içinden gelir:

```yaml
group-id: order-service
```

Listener'ın yalnızca value alması da mümkündür:

```java
@KafkaListener(topics = "orders")
public void consume(String value) {
    System.out.println(value);
}
```

Ancak öğrenme aşamasında `ConsumerRecord` kullanmak topic, partition, offset ve key'i görmemizi sağlar.

---

## 8. Uygulamayı çalıştırma

Önce Kafka:

```powershell
docker compose up -d
```

Sonra Spring Boot:

```powershell
.\mvnw.cmd spring-boot:run
```

---

## 9. HTTP üzerinden event gönderme

```powershell
Invoke-RestMethod -Method Post `
  -Uri "http://localhost:8080/orders/order-1/events?type=CREATED"
```

Diğer eventler:

```powershell
Invoke-RestMethod -Method Post `
  -Uri "http://localhost:8080/orders/order-1/events?type=PAID"

Invoke-RestMethod -Method Post `
  -Uri "http://localhost:8080/orders/order-2/events?type=CREATED"

Invoke-RestMethod -Method Post `
  -Uri "http://localhost:8080/orders/order-1/events?type=SHIPPED"
```

Örnek HTTP yanıtı:

```json
{
  "orderId": "order-1",
  "eventType": "CREATED",
  "message": "Event gönderim için Kafka producer'a verildi."
}
```

Örnek consumer logu:

```text
topic=orders partition=1 offset=0 key=order-1 value=CREATED
topic=orders partition=1 offset=1 key=order-1 value=PAID
topic=orders partition=2 offset=0 key=order-2 value=CREATED
topic=orders partition=1 offset=2 key=order-1 value=SHIPPED
```

Partition numaraları ortamda farklı olabilir.

---

## 10. Bu ilk controller'daki önemli eksik

Şu kod asenkron çalışır:

```java
kafkaTemplate.send("orders", orderId, type);
```

Metot bir future döndürür fakat ilk controller bunu beklememektedir.

Dolayısıyla HTTP yanıtındaki:

```text
Event gönderim için Kafka producer'a verildi.
```

ifadesi, broker'ın mesajı kesin kabul ettiği anlamına gelmez. Yalnızca gönderim işleminin başlatıldığını gösterir.

Broker kapalıysa HTTP yanıtı başarılı dönebilir, Kafka gönderimi daha sonra başarısız olabilir.

Bu eksiklik Ders 3'te düzeltilecektir.

---

## 11. Consumer group'u kontrol etme

```powershell
docker exec kafka-lab `
  /opt/kafka/bin/kafka-consumer-groups.sh `
  --bootstrap-server localhost:9092 `
  --describe `
  --group order-service
```

Örnek:

```text
GROUP          TOPIC   PARTITION CURRENT-OFFSET LOG-END-OFFSET LAG
order-service  orders  0         3              3              0
order-service  orders  1         7              7              0
order-service  orders  2         2              2              0
```

Offset ve lag ayrıntıları Ders 5'te incelenecektir.

---

## 12. Sık karşılaşılan sorunlar

### `KafkaTemplate` bean'i bulunamadı

Kontrol edilmesi gerekenler:

- `spring-kafka` bağımlılığı mevcut mu?
- Ana `@SpringBootApplication` sınıfı kök package içinde mi?
- Kafka auto-configuration exclude edilmiş mi?

Önerilen package düzeni:

```text
com.example.kafkalab
├── KafkaLabApplication
├── KafkaTopicConfiguration
├── OrderEventController
└── OrderEventConsumer
```

### Consumer eski kayıtları okumuyor

Yeni group için:

```yaml
auto-offset-reset: earliest
```

Ancak group'un committed offset'i varsa `earliest` her başlangıçta başa döndürmez.

### Uygulama container içindeyken `localhost:9092` çalışmıyor

Container açısından `localhost` kendisidir. Compose ağı içindeki broker adresi kullanılmalıdır:

```text
kafka:29092
```

---

## 13. Bu dersten kalması gerekenler

1. `KafkaTemplate` producer erişimini sağlar.
2. `@KafkaListener` consumer endpoint'i oluşturur.
3. Kafka key olarak `orderId` kullanmak aynı siparişin ordering ihtiyacını destekler.
4. `ConsumerRecord` metadata'yı görünür yapar.
5. `send()` asenkrondur; future sonucuna bakmadan broker başarısı doğrulanmış olmaz.

## Tamamlanma kontrolü

- [x] `orders` topic'i uygulama tarafından oluşturuldu.
- [x] REST endpoint üzerinden String event gönderildi.
- [x] Key olarak `orderId` kullanıldı.
- [x] Consumer key, value, partition ve offset'i yazdırdı.
- [x] Asenkron send sonucunun henüz ele alınmadığı fark edildi.

## Kaynak

- [Spring Boot — Apache Kafka Support](https://docs.spring.io/spring-boot/reference/messaging/kafka.html)

