# Ders 5 — Consumer, `poll()`, Offset, Commit ve Lag

> **Not:** Bu ders yazıldığında proje düz paket yapısındaydı (`event`, `exception`, `infrastructure`). Proje o günden sonra hexagonal mimariye taşındı; ders metnindeki paket adları tarihsel olarak korunmuştur. Sınıfların güncel yerleri için [`CLAUDE.md`](../CLAUDE.md) ve README'deki **Proje yapısı** bölümüne bakın.


**Durum:** ✅ Tamamlandı  
**Topic:** `order-events`  
**Consumer group:** `order-service`

## Dersin hedefi

`@KafkaListener` bize basit bir metot gösterir:

```java
@KafkaListener(topics = "order-events")
public void consume(
        ConsumerRecord<String, OrderEvent> record) {
    // Event işle
}
```

Ancak Spring Kafka arka planda consumer group üyeliği, `poll()` çağrıları, partition assignment, offset ve commit işlemlerini yönetir.

Bu derste görünmeyen mekanizmayı inceleyeceğiz.

---

## 1. Consumer'ın temel döngüsü

Basitleştirilmiş görünüm:

```java
while (running) {
    ConsumerRecords<K, V> records = consumer.poll(timeout);

    for (ConsumerRecord<K, V> record : records) {
        listener.onMessage(record);
    }

    consumer.commitSync();
}
```

Gerçek Spring Kafka container kodu bundan daha karmaşıktır. Ancak temel akış:

```text
poll
  ↓
recordları listener'a ver
  ↓
başarılı recordların offsetlerini yönet
  ↓
yeniden poll
```

Consumer yalnızca Kafka'dan veri çekmez; düzenli `poll()` çağrılarıyla group içinde sağlıklı biçimde ilerlediğini de gösterir.

---

## 2. Consumer group'a katılma

Consumer başladığında:

1. `group.id` ile group coordinator'ı bulur.
2. Consumer group'a katılır.
3. Topic subscription bilgisini gönderir.
4. Partition'lar grup üyelerine dağıtılır.
5. Consumer kendisine atanan partition'ları okumaya başlar.

Yapılandırmamız:

```yaml
spring:
  kafka:
    consumer:
      group-id: order-service
```

Topic:

```text
order-events
├── P0
├── P1
└── P2
```

Tek consumer:

```text
consumer-1 → P0, P1, P2
```

Üç consumer:

```text
consumer-1 → P0
consumer-2 → P1
consumer-3 → P2
```

Beş consumer:

```text
consumer-1 → P0
consumer-2 → P1
consumer-3 → P2
consumer-4 → boşta
consumer-5 → boşta
```

Geleneksel group modelinde bir partition aynı group içinde aynı anda tek consumer'a atanır.

---

## 3. Spring Kafka concurrency

Tek uygulama instance'ı içinde birden fazla Kafka consumer oluşturabiliriz:

```yaml
spring:
  kafka:
    listener:
      concurrency: 3
```

Bu ayar üç ayrı consumer thread/container child oluşturur:

```text
Tek Spring Boot instance
├── consumer thread 1
├── consumer thread 2
└── consumer thread 3
```

İki pod ve her pod'da concurrency `3`:

```text
2 pod × 3 concurrency = 6 consumer
```

Topic üç partition ise:

```text
3 consumer aktif
3 consumer boşta
```

Kapasite kuralı:

```text
Aktif consumer paralelliği ≤ partition sayısı
```

Bu, daha fazla consumer çalıştırmanın hiçbir faydası yok demek değildir; boş consumer failover sonrası aktif hale gelebilir. Ancak normal durumda aynı anda record işleyen consumer sayısı partition sayısını aşamaz.

---

## 4. Üç farklı offset konumu

Partition'da kayıtlar:

```text
offset: 0 1 2 3 4 5 6 7 8 9
```

### Log end offset

Partition'a yazılacak sonraki offset:

```text
log end offset = 10
```

Mevcut son kaydın offset'i `9`, sonraki kayıt `10` olacağı için log end offset `10`'dur.

### Consumer position

Consumer'ın bir sonraki fetch/okuma konumu:

```text
position = 8
```

Position consumer'ın memory içindeki güncel ilerleme konumudur. Her zaman committed offset ile aynı olmak zorunda değildir.

### Committed offset

Consumer yeniden başladığında group'un devam edeceği konum:

```text
committed offset = 5
```

Kafka commit sırasında son işlenen offset'i değil, bir sonraki okunacak offset'i saklar.

Offset `4` başarıyla işlendiğinde:

```text
commit = 5
```

Bu ayrım çok önemlidir:

```text
“offset 5 commit edildi”
=
“yeniden başlarsam offset 5'ten devam et”
```

---

## 5. Consumer lag

Kabaca:

```text
lag = log end offset - committed offset
```

Örnek:

```text
log end offset  = 10
committed offset = 5

lag = 10 - 5 = 5
```

Commit edilmemiş kayıtlar:

```text
offset 5, 6, 7, 8, 9
```

Group'u incele:

```powershell
docker exec kafka-lab `
  /opt/kafka/bin/kafka-consumer-groups.sh `
  --bootstrap-server localhost:9092 `
  --describe `
  --group order-service
```

Örnek çıktı:

```text
GROUP          TOPIC          PARTITION CURRENT-OFFSET LOG-END-OFFSET LAG
order-service  order-events   0         25             25             0
order-service  order-events   1         17             20             3
order-service  order-events   2         12             18             6
```

Toplam lag:

```text
0 + 3 + 6 = 9
```

### Lag tek başına yeterli metrik mi?

Hayır. Şunlarla birlikte değerlendirilmelidir:

- Incoming records/sec
- Processed records/sec
- Lag sürekli artıyor mu?
- Lag yalnızca bir partition'da mı?
- Consumer çalışıyor mu?
- Record işleme süresi
- DLT ve hata oranı

Yüksek lag, consumer'ın kesin bozuk olduğu anlamına gelmez; kısa süreli trafik artışı olabilir. Sürekli büyüyen lag kapasite veya hata problemine işaret eder.

---

## 6. Commit mesajı silmez

Offset commit edildiğinde Kafka mesajı silinmez.

Commit yalnızca şu bilgiyi kaydeder:

```text
order-service grubu
order-events partition 1 için
offset 18'den devam edecek
```

Bu bilgiler Kafka'nın internal topic'inde saklanır:

```text
__consumer_offsets
```

Mesajın Kafka'dan ne zaman silineceğini şunlar belirler:

- Topic retention
- Topic size limitleri
- Log compaction

Başka group aynı mesajları bağımsız okuyabilir:

```yaml
group-id: notification-service
```

```yaml
group-id: analytics-service
```

Her group'un committed offset'i ayrıdır.

---

## 7. `auto.offset.reset`

Laboratuvar ayarı:

```yaml
auto-offset-reset: earliest
```

Bu ayar her başlangıçta topic'in başına dönmez.

Yalnızca:

- Group için committed offset yoksa,
- Committed offset retention nedeniyle artık mevcut değilse,
- Offset geçersiz hale geldiyse

devreye girer.

| Değer | Davranış |
|---|---|
| `earliest` | Mevcut en eski kayıttan başla |
| `latest` | Bundan sonra gelecek kayıtlardan başla |
| `none` | Offset yoksa hata ver |
| `by_duration:PT1H` | Belirtilen süre öncesinden başla |

Yeni group örneği:

```yaml
group-id: order-service-v2
auto-offset-reset: earliest
```

Bu group için offset bulunmadığından mevcut en eski kayıttan başlanır.

---

## 8. Auto commit ve Spring container commit'i

Kafka client auto commit özelliğini kapattık:

```yaml
enable-auto-commit: false
```

Offsetleri Spring Kafka listener container yönetiyor.

Bu iki kavram karıştırılmamalıdır:

```text
Kafka client enable.auto.commit
Spring Kafka AckMode
```

`enable.auto.commit=false` olduğunda Spring container yine otomatik biçimde commit yapabilir. “Auto commit kapalı” demek mutlaka listener'ın elle acknowledgment yapacağı anlamına gelmez.

---

## 9. Spring Kafka AckMode seçenekleri

Spring Kafka'nın yaygın varsayılanı:

```text
BATCH
```

| AckMode | Commit zamanı |
|---|---|
| `RECORD` | Her listener çağrısı başarıyla döndüğünde |
| `BATCH` | Bir `poll()` ile gelen kayıtların tamamı işlendiğinde |
| `MANUAL` | Listener `acknowledge()` çağırdığında; batch semantiğiyle |
| `MANUAL_IMMEDIATE` | Listener thread'inde `acknowledge()` çağrıldığında hemen |

Laboratuvarda davranışı daha net görmek için:

```yaml
spring:
  kafka:
    listener:
      ack-mode: record
```

`RECORD` modunda listener başarıyla döndüğünde ilgili record'un offset'i commit edilmeye uygun hale gelir.

---

## 10. At-least-once neden duplicate oluşturabilir?

Kritik crash penceresi:

1. Consumer offset `15` eventini okur.
2. Veritabanına başarıyla yazar.
3. Uygulama offset commit etmeden çöker.
4. Consumer yeniden başlar.
5. Committed offset hâlâ `15` olduğu için aynı event tekrar gelir.
6. Veritabanına ikinci kez yazılabilir.

```text
DB işlemi başarılı
       ↓
uygulama çöktü
       ↓
offset commit edilmedi
       ↓
aynı event tekrar geldi
```

Bu nedenle:

> Bir eventin daha önce gelmiş olması, tekrar gelmeyeceği anlamına gelmez.

Consumer işlemlerinin idempotent olması gerekir.

İlk tasarım fikri:

```sql
CREATE TABLE processed_event (
    event_id UUID PRIMARY KEY,
    processed_at TIMESTAMP NOT NULL
);
```

Aynı `eventId` tekrar geldiğinde:

```text
eventId zaten mevcut → ikinci business işlem uygulanmaz
```

Bu yaklaşım ileride inbox/idempotent consumer dersinde uygulanacaktır.

---

## 11. Manuel acknowledgment

Yapılandırma:

```yaml
spring:
  kafka:
    listener:
      ack-mode: manual_immediate
```

Consumer:

```java
package com.example.kafkalab.infrastructure;

import com.example.kafkalab.event.OrderEvent;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.support.Acknowledgment;
import org.springframework.stereotype.Component;

@Component
public class OrderEventConsumer {

    @KafkaListener(topics = "order-events")
    public void consume(
            ConsumerRecord<String, OrderEvent> record,
            Acknowledgment acknowledgment) {

        OrderEvent event = record.value();

        processEvent(event);

        acknowledgment.acknowledge();
    }

    private void processEvent(OrderEvent event) {
        System.out.printf(
                "İşleniyor: eventId=%s type=%s%n",
                event.eventId(),
                event.eventType()
        );
    }
}
```

`processEvent()` exception fırlatırsa:

```java
processEvent(event);            // exception
acknowledgment.acknowledge();   // çalışmaz
```

Offset commit edilmez ve event yeniden teslim edilebilir.

Manuel acknowledgment şu problemi çözmez:

```text
DB commit başarılı
Kafka offset commit başarısız
```

Event tekrar gelebilir. Çözüm yine idempotent consumer veya uygun transaction/outbox-inbox tasarımıdır.

Genellikle önce container-managed `RECORD` veya `BATCH` kullanmak daha basittir. Manuel acknowledgment yalnızca commit zamanını gerçekten kontrol etmemiz gereken durumlarda seçilmelidir.

---

## 12. Tehlikeli asenkron consumer

Riskli kod:

```java
@KafkaListener(topics = "order-events")
public void consume(OrderEvent event) {

    CompletableFuture.runAsync(() -> {
        processEvent(event);
    });
}
```

Akış:

```text
Listener hemen döndü
       ↓
Spring başarılı kabul etti
       ↓
offset commit edildi
       ↓
asenkron işlem daha sonra başarısız oldu
```

Sonuç: Group açısından event işlenmiş kabul edilir ama gerçek business işlem başarısızdır.

Consumer içinde asenkron işleme yapılacaksa:

- Offset yönetimi
- Partition ordering
- Hata yönetimi
- In-flight record sınırı
- Shutdown davranışı

ayrıca tasarlanmalıdır.

---

## 13. `max.poll.records`

```yaml
spring:
  kafka:
    consumer:
      properties:
        "[max.poll.records]": 100
```

Tek `poll()` çağrısında en fazla kaç record getirileceğini sınırlar.

Örnek:

```text
500 record × 2 saniye = 1000 saniye
```

Ancak:

```text
max.poll.interval.ms = 300 saniye
```

Consumer zamanında tekrar `poll()` çağıramazsa başarısız kabul edilip rebalance başlatılabilir.

Kaba kapasite kontrolü:

```text
max.poll.records × en kötü record işleme süresi
<
max.poll.interval.ms
```

Recordlar farklı sürede işleniyorsa ortalama değil, kötü durum ve güvenlik payı düşünülmelidir.

---

## 14. `max.poll.interval.ms` ve `session.timeout.ms`

| Ayar | Algıladığı durum |
|---|---|
| `session.timeout.ms` | Consumer öldü veya broker'la iletişim kuramıyor |
| `max.poll.interval.ms` | Uygulama yaşıyor ama record işlemeyi bitiremiyor |

Örnek:

```java
@KafkaListener(topics = "order-events")
public void consume(OrderEvent event)
        throws InterruptedException {
    Thread.sleep(400_000);
}
```

Varsayılan `max.poll.interval.ms` beş dakika ise consumer zamanında poll yapamaz. Group partition'ları başka consumer'a atayabilir ve aynı kayıt yeniden işlenebilir.

---

## 15. Laboratuvar yapılandırması

```yaml
spring:
  kafka:
    consumer:
      group-id: order-service
      client-id: order-consumer
      auto-offset-reset: earliest
      enable-auto-commit: false

      key-deserializer: org.apache.kafka.common.serialization.StringDeserializer
      value-deserializer: org.springframework.kafka.support.serializer.JacksonJsonDeserializer

      properties:
        "[spring.json.use.type.headers]": false
        "[spring.json.value.default.type]": com.example.kafkalab.event.OrderEvent
        "[spring.json.trusted.packages]": com.example.kafkalab.event

        "[max.poll.records]": 100
        "[max.poll.interval.ms]": 300000

    listener:
      concurrency: 3
      ack-mode: record
```

Thread bilgisini logla:

```java
System.out.printf(
        "thread=%s partition=%d offset=%d eventId=%s type=%s%n",
        Thread.currentThread().getName(),
        record.partition(),
        record.offset(),
        event.eventId(),
        event.eventType()
);
```

Üç consumer thread'in farklı partition'ları işlediği görülebilir.

---

## 16. Bu dersten kalması gerekenler

1. Commit, “bu event bir daha gelmez” garantisi değildir.
2. Kafka committed offset olarak bir sonraki okunacak konumu saklar.
3. Lag, log end offset ile committed offset arasındaki farktır.
4. `earliest` her restart'ta başa dönmez.
5. `enable.auto.commit=false`, Spring'in offset commit etmeyeceği anlamına gelmez.
6. DB işlemi ve Kafka offset commit'i atomik olmadığı için duplicate oluşabilir.
7. Listener içinde kontrolsüz asenkron işlem mesaj kaybına yol açabilir.
8. Poll kapasitesi, worst-case record işleme süresine göre ayarlanmalıdır.

## Tamamlanma kontrolü

- [x] Log end offset, position ve committed offset ayrıldı.
- [x] Consumer lag komutla görüntülendi.
- [x] `auto.offset.reset` davranışı açıklandı.
- [x] AckMode seçenekleri incelendi.
- [x] At-least-once duplicate penceresi çizildi.
- [x] Manual acknowledgment örneği yazıldı.
- [x] Asenkron consumer antipattern'i incelendi.
- [x] Poll süresi kapasite hesabı yapıldı.

## Kaynaklar

- [Apache Kafka Consumer Configurations](https://kafka.apache.org/43/configuration/consumer-configs/)
- [Spring Kafka — Message Listener Container](https://docs.spring.io/spring-kafka/reference/kafka/receiving-messages/message-listener-container.html)

