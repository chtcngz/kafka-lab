# Ders 3 — Producer Güvenilirliği ve Hata Yönetimi

> **Not:** Bu ders yazıldığında proje düz paket yapısındaydı (`event`, `exception`, `infrastructure`). Proje o günden sonra hexagonal mimariye taşındı; ders metnindeki paket adları tarihsel olarak korunmuştur. Sınıfların güncel yerleri için [`CLAUDE.md`](../CLAUDE.md) ve README'deki **Proje yapısı** bölümüne bakın.


**Durum:** ✅ Tamamlandı  
**Topic:** `orders`  
**Mesaj tipi:** String key + String value

## Dersin hedefi

Ders 2'de şu çağrıyı yaptık:

```java
kafkaTemplate.send("orders", orderId, type);
```

Fakat send sonucunu beklemeden başarılı HTTP yanıtı döndürdük. Bu derste:

- Kafka acknowledgment sonucunu işleyeceğiz,
- başarısız gönderimi HTTP `503` olarak döndüreceğiz,
- başarılı gönderimde topic, partition ve offset göstereceğiz,
- `acks`, idempotence, retry, batching, compression ve timeout ayarlarını inceleyeceğiz.

---

## 1. `KafkaTemplate.send()` ne döndürür?

`send()` asenkrondur:

```java
CompletableFuture<SendResult<K, V>>
```

Akış:

```text
send() çağrıldı
    ↓
record producer buffer'a girdi
    ↓
broker'a request gönderildi
    ↓
broker başarılı veya başarısız sonuç döndürdü
    ↓
future tamamlandı
```

Future başarılı olduğunda `SendResult` üzerinden metadata alınabilir:

```text
topic
partition
offset
timestamp
```

---

## 2. HTTP yanıt sözleşmesi

`PublishResponse.java`:

```java
package com.example.kafkalab.infrastructure;

public record PublishResponse(
        boolean success,
        String code,
        String message,
        String topic,
        Integer partition,
        Long offset
) {
}
```

Başarılı örnek:

```json
{
  "success": true,
  "code": "EVENT_PUBLISHED",
  "message": "Sipariş eventi gönderildi.",
  "topic": "orders",
  "partition": 1,
  "offset": 42
}
```

Başarısız örnek:

```json
{
  "success": false,
  "code": "KAFKA_PUBLISH_FAILED",
  "message": "Sipariş eventi gönderilemedi.",
  "topic": null,
  "partition": null,
  "offset": null
}
```

---

## 3. Producer sonucunu bekleyen controller

`OrderEventController.java`:

```java
package com.example.kafkalab.infrastructure;

import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;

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

    private final KafkaTemplate<String, String> kafkaTemplate;

    public OrderEventController(
            KafkaTemplate<String, String> kafkaTemplate) {
        this.kafkaTemplate = kafkaTemplate;
    }

    @PostMapping("/{orderId}/events")
    public CompletableFuture<ResponseEntity<PublishResponse>> publish(
            @PathVariable String orderId,
            @RequestParam String type) {

        return kafkaTemplate
                .send("orders", orderId, type)
                .handle((result, error) -> {

                    if (error != null) {
                        Throwable cause = unwrap(error);

                        log.error(
                                "Event gönderilemedi. orderId={}, type={}",
                                orderId,
                                type,
                                cause
                        );

                        return ResponseEntity
                                .status(HttpStatus.SERVICE_UNAVAILABLE)
                                .body(new PublishResponse(
                                        false,
                                        "KAFKA_PUBLISH_FAILED",
                                        "Sipariş eventi gönderilemedi.",
                                        null,
                                        null,
                                        null
                                ));
                    }

                    var metadata = result.getRecordMetadata();

                    log.info(
                            "Event gönderildi. orderId={}, topic={}, partition={}, offset={}",
                            orderId,
                            metadata.topic(),
                            metadata.partition(),
                            metadata.offset()
                    );

                    return ResponseEntity.ok(
                            new PublishResponse(
                                    true,
                                    "EVENT_PUBLISHED",
                                    "Sipariş eventi gönderildi.",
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

### Neden `handle()`?

`handle()` hem başarılı sonucu hem hatayı tek yerde ele alır:

```java
.handle((result, error) -> {
    if (error != null) {
        // hata
    }

    // başarı
});
```

Başka seçenekler de vardır:

```java
thenApply(...)
exceptionally(...)
whenComplete(...)
```

Burada başarı ve hata durumunda farklı `ResponseEntity` üretmek için `handle()` uygundur.

### Neden `503 Service Unavailable`?

Kafka erişilemediğinde problem istemcinin request formatı değildir. Servis geçici olarak isteği tamamlayamamaktadır.

```text
400 → istemci hatası
500 → genel sunucu hatası
503 → geçici bağımlılık/servis erişim problemi
```

---

## 4. Producer güvenilirlik yapılandırması

`application.yml` producer bölümü:

```yaml
spring:
  kafka:
    bootstrap-servers: localhost:9092

    producer:
      client-id: order-api
      acks: all

      key-serializer: org.apache.kafka.common.serialization.StringSerializer
      value-serializer: org.apache.kafka.common.serialization.StringSerializer

      properties:
        "[enable.idempotence]": true
        "[max.in.flight.requests.per.connection]": 5

        "[linger.ms]": 10
        "[batch.size]": 32768
        "[compression.type]": zstd

        "[request.timeout.ms]": 5000
        "[delivery.timeout.ms]": 15000
        "[max.block.ms]": 10000
```

---

## 5. `acks` ayarı

### `acks=0`

Producer broker yanıtını beklemez.

```text
producer → gönderir → başarılı varsayar
```

En düşük latency'yi sağlayabilir ancak veri kaybı riski yüksektir.

### `acks=1`

Partition leader kaydı kabul ettiğinde başarılı sayılır.

```text
producer → leader
             ↓ ack
```

Follower replikalara kopyalanmadan leader kaybedilirse kayıt kaybolabilir.

### `acks=all`

Leader, kayıt gerekli in-sync replica'lara ulaştıktan sonra acknowledgment verir.

```text
producer
   ↓
leader
   ├── follower
   └── follower
         ↓
        ack
```

Tek broker laboratuvarında replication factor `1` olduğu için dayanıklılık artışı sınırlıdır; ayarın gerçek etkisi çok broker'lı cluster'da görülür.

---

## 6. Idempotent producer

```yaml
"[enable.idempotence]": true
```

Şu problem için kullanılır:

```text
Producer record gönderdi
Broker kaydetti
Ack ağda kayboldu
Producer retry yaptı
```

Idempotence kapalıysa aynı producer retry'sı duplicate kayıt oluşturabilir.

Idempotent producer, producer ID ve sequence number kullanarak broker tarafında aynı producer session içindeki retry duplicate'lerini engeller.

### Ne çözmez?

Şu iki API çağrısı business açısından duplicate olabilir:

```text
POST /orders/order-1/events?type=CREATED
POST /orders/order-1/events?type=CREATED
```

Producer bunları iki farklı send olarak görür. Idempotent producer business duplicate'lerini engellemez.

Business duplicate için ileride:

```text
eventId
inbox
unique constraint
```

kullanacağız.

---

## 7. `max.in.flight.requests.per.connection`

```yaml
"[max.in.flight.requests.per.connection]": 5
```

Producer bir bağlantıda acknowledgment beklemeden en fazla kaç request gönderebileceğini belirler.

Değer yükseldikçe throughput artabilir. Ancak idempotence ve retry ordering garantileriyle uyumlu olması gerekir.

Laboratuvar değerimiz:

```text
5
```

---

## 8. Batching

### `linger.ms`

```yaml
"[linger.ms]": 10
```

Producer daha büyük batch oluşturabilmek için kısa süre bekleyebilir.

```text
record 1 ┐
record 2 ├── batch → broker
record 3 ┘
```

Trade-off:

```text
Daha yüksek linger → daha iyi batching, potansiyel daha yüksek latency
Daha düşük linger  → daha düşük bekleme, potansiyel daha küçük batch
```

### `batch.size`

```yaml
"[batch.size]": 32768
```

Aynı partition için oluşturulan batch'in byte hedefini belirler.

Batch'ler partition bazlıdır. Farklı partition kayıtları aynı batch içinde birleşmez.

---

## 9. Compression

```yaml
"[compression.type]": zstd
```

Producer batch'i sıkıştırarak:

- Network trafiğini,
- Broker disk kullanımını,
- Replication trafiğini

azaltabilir.

Karşılığında producer ve broker CPU kullanımı artabilir.

Sıkıştırma tek kayıt yerine batch üzerinde daha verimli çalıştığı için batching ayarlarıyla birlikte düşünülmelidir.

---

## 10. Timeout ayarları

### `request.timeout.ms`

```yaml
"[request.timeout.ms]": 5000
```

Tek bir broker request'i için cevap bekleme sınırıdır.

### `delivery.timeout.ms`

```yaml
"[delivery.timeout.ms]": 15000
```

Bir record'un send çağrısından başarılı veya başarısız sonuca ulaşmasına kadar geçen toplam teslim süresini sınırlar.

Bu süre:

- Batch beklemesini,
- Request sürelerini,
- Retry'ları

kapsar.

### `max.block.ms`

```yaml
"[max.block.ms]": 10000
```

`send()` çağrısının metadata bekleme veya producer buffer doluluğu nedeniyle ne kadar bloklanabileceğini sınırlar.

Asenkron send her durumda sıfır süre bloklanır anlamına gelmez. Metadata bulunması veya buffer'ın dolması sırasında çağrı bloklanabilir.

---

## 11. Başarılı test

```powershell
Invoke-RestMethod -Method Post `
  -Uri "http://localhost:8080/orders/order-1/events?type=CREATED"
```

Örnek yanıt:

```json
{
  "success": true,
  "code": "EVENT_PUBLISHED",
  "message": "Sipariş eventi gönderildi.",
  "topic": "orders",
  "partition": 1,
  "offset": 8
}
```

Burada HTTP başarısı broker acknowledgment sonucu alındıktan sonra üretilmektedir.

---

## 12. Kafka kapalıyken hata testi

Kafka'yı durdur:

```powershell
docker compose stop kafka
```

Request gönder:

```powershell
Invoke-RestMethod -Method Post `
  -Uri "http://localhost:8080/orders/order-1/events?type=CREATED"
```

Timeout ayarlarına bağlı beklemeden sonra beklenen HTTP durumu:

```text
503 Service Unavailable
```

Kafka'yı tekrar başlat:

```powershell
docker compose start kafka
```

---

## 13. API başarısı neyi garanti ediyor?

Başarılı producer sonucu şu anlama gelir:

```text
Kafka broker record'u producer yapılandırmasına uygun biçimde kabul etti.
```

Şunları garanti etmez:

- Consumer eventi işledi.
- Veritabanı güncellendi.
- Bildirim gönderildi.
- Event hiçbir zaman duplicate gelmeyecek.
- Event retention süresince sonsuza kadar saklanacak.

Producer acknowledgment ile consumer business başarısı farklı aşamalardır.

---

## 14. Bu dersten kalması gerekenler

1. `KafkaTemplate.send()` sonucunu kontrol etmeden broker başarısı iddia edilmemelidir.
2. `acks=all` producer dayanıklılık politikasının parçasıdır.
3. Idempotent producer retry duplicate'lerini önler; business duplicate'lerini önlemez.
4. `linger.ms`, `batch.size` ve compression birlikte değerlendirilir.
5. `request.timeout`, `delivery.timeout` ve `max.block` farklı sınırları kontrol eder.
6. Kafka'nın record'u kabul etmesi consumer'ın business işlemini tamamladığı anlamına gelmez.

## Tamamlanma kontrolü

- [x] HTTP yanıtı Kafka send future sonucuna bağlandı.
- [x] Başarı yanıtında topic, partition ve offset döndürüldü.
- [x] Kafka kapalıyken HTTP `503` üretildi.
- [x] `acks=all` ve idempotence etkinleştirildi.
- [x] Batching, compression ve timeout ayarları eklendi.

## Kaynaklar

- [Spring Boot — Apache Kafka Support](https://docs.spring.io/spring-boot/reference/messaging/kafka.html)
- [Apache Kafka Producer Configurations](https://kafka.apache.org/43/configuration/producer-configs/)

