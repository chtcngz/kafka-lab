# Ders 6 — Consumer Rebalancing

> **Not:** Bu ders yazıldığında proje düz paket yapısındaydı (`event`, `exception`, `infrastructure`). Proje o günden sonra hexagonal mimariye taşındı; ders metnindeki paket adları tarihsel olarak korunmuştur. Sınıfların güncel yerleri için [`CLAUDE.md`](../CLAUDE.md) ve README'deki **Proje yapısı** bölümüne bakın.


Bu derste consumer group üyeliği değiştiğinde partition sahipliğinin nasıl yeniden dağıtıldığını, bunun işleme sürekliliğine ve duplicate riskine etkisini inceliyoruz.

## 1. Rebalance nedir?

Rebalance, bir consumer group içindeki topic partition'larının grup üyeleri arasında yeniden dağıtılmasıdır.

`order-events` topic'inin üç partition'ı olduğunu düşünelim:

```text
order-events
  partition-0
  partition-1
  partition-2
```

Tek consumer varken bütün partition'lar ona atanabilir:

```text
consumer-a → partition-0, partition-1, partition-2
```

İkinci consumer gruba katıldığında dağılım değişir:

```text
consumer-a → partition-0, partition-1
consumer-b → partition-2
```

`consumer-b` ayrıldığında onun partition'ı yeniden bir üyeye atanır:

```text
consumer-a → partition-0, partition-1, partition-2
```

Dağılımın tam olarak hangi consumer'a hangi partition'ı vereceği assignor'a bağlıdır. Üç partition ve iki consumer için genel beklenti `2 + 1` dağılımıdır.

## 2. Rebalance hangi durumlarda oluşur?

- Yeni consumer group'a katıldığında
- Consumer normal şekilde kapandığında
- Consumer çöktüğünde veya broker ile iletişimi kesildiğinde
- Consumer `max.poll.interval.ms` içinde yeniden `poll()` yapamadığında
- Topic'in partition sayısı değiştiğinde
- Subscription kapsamı değiştiğinde
- Group protokolü ya da partition atama stratejisi değiştiğinde

Farklı consumer group'lar birbirinden bağımsızdır. `order-service` grubundaki rebalance, `notification-service` grubunun partition atamalarını değiştirmez.

## 3. Partition sayısı paralelliğin üst sınırıdır

Aynı group içinde bir partition aynı anda yalnızca bir consumer'a atanır. Bu nedenle üç partition'lı bir topic'te altı consumer çalıştırılırsa:

```text
3 partition + 6 consumer
→ 3 aktif consumer
→ 3 boş consumer
```

Spring Kafka'da toplam consumer sayısı kabaca şöyledir:

```text
uygulama instance sayısı × listener concurrency
```

İki pod ve her pod'da `concurrency: 3` varsa altı consumer oluşur. Topic üç partition'lıysa bunların yalnızca üçü aktif kayıt işleyebilir.

## 4. Rebalance ve duplicate riski

Bir partition'da son commit edilmiş offset'in `18` olduğunu, consumer'ın `18` ve `19` numaralı kayıtları işlediğini fakat yeni offset'i henüz commit etmediğini düşünelim.

```text
Committed offset: 18
İşlendi ama commit edilmedi: 18, 19
```

Consumer partition'ı kaybederse yeni sahibi son commit edilmiş konumdan devam eder:

```text
18 → yeniden teslim edilebilir
19 → yeniden teslim edilebilir
```

Bu, at-least-once teslim modelinin normal sonucudur. İşlemci `eventId` gibi benzersiz bir kimlik üzerinden idempotent olmalıdır.

Offset'i işleme başlamadan önce commit etmek ise ters riski oluşturur:

```text
offset commit edildi
→ uygulama çöktü
→ iş etkisi oluşmadı
→ kayıt yeniden gelmedi
```

Genel yaklaşım:

```text
Önce başarılı işle → sonra offset'i commit et
```

Laboratuvardaki ayarımız:

```yaml
spring:
  kafka:
    listener:
      ack-mode: record
```

`RECORD`, listener başarılı döndükten sonra kaydın offset'ini commit edilmeye uygun hâle getirir. Buna rağmen veritabanı işlemi ile Kafka offset commit'i tek atomik işlem olmadığı için duplicate ihtimali tamamen ortadan kalkmaz.

## 5. Eager ve cooperative rebalance

### Eager rebalance

Klasik eager yaklaşımda bütün üyeler mevcut partition'larını bırakır, dağılım yeniden hesaplanır ve partition'lar tekrar atanır.

```text
tüketim durur
→ bütün atamalar bırakılır
→ yeni dağılım hesaplanır
→ tüketim devam eder
```

Bu yaklaşım kısa süreli bir toplu duraklama oluşturabilir.

### Cooperative rebalance

Cooperative yaklaşımda yalnızca taşınması gereken partition'ların sahipliği değiştirilir. Diğer partition'lar çalışmaya devam edebilir.

```text
Önce:
consumer-a → p0, p1
consumer-b → p2

consumer-c katılınca:
consumer-a → p0
consumer-b → p2
consumer-c → p1
```

Bu örnekte yalnızca `p1` taşınır.

## 6. Yeni consumer group protokolü

Kafka 4.x ile yeni consumer group protokolü kullanılabilir. Kafka client tarafında açıkça etkinleştirmek için:

```yaml
spring:
  kafka:
    consumer:
      properties:
        "[group.protocol]": consumer
```

Broker logundaki şu metadata özelliği broker'ın yeni protokolü desteklediğini gösterir:

```text
FeatureLevelRecord(name='group.version', featureLevel=1)
```

Bu satır consumer'ın otomatik olarak yeni protokolü kullandığını göstermez; client yapılandırması ayrıca yapılmalıdır.

Yeni protokol kullanılırken klasik protokole ait şu ayarları client'a eklemeyiz:

```text
heartbeat.interval.ms
session.timeout.ms
partition.assignment.strategy
```

Heartbeat ve session timeout davranışını broker yönetir. `max.poll.interval.ms` ise uygulamanın kayıtları işleyerek ilerleyip ilerlemediğini denetlemeye devam eder.

Örnek consumer yapılandırması:

```yaml
spring:
  kafka:
    consumer:
      group-id: order-service
      client-id: order-consumer
      enable-auto-commit: false
      auto-offset-reset: earliest

      properties:
        "[group.protocol]": consumer
        "[spring.json.use.type.headers]": false
        "[spring.json.value.default.type]": com.example.kafkalab.event.OrderEvent
        "[spring.json.trusted.packages]": com.example.kafkalab.event
        "[max.poll.records]": 100
        "[max.poll.interval.ms]": 300000

    listener:
      concurrency: 1
      ack-mode: record
```

## 7. Listener'da assignment'ı gözlemleme

Partition, offset ve thread adını loglayalım:

```java
package com.example.kafkalab.infrastructure;

import com.example.kafkalab.event.OrderEvent;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;

@Component
public class OrderEventConsumer {

    private static final Logger log =
            LoggerFactory.getLogger(OrderEventConsumer.class);

    @KafkaListener(topics = "order-events")
    public void consume(ConsumerRecord<String, OrderEvent> record) {
        log.info(
                "thread={}, partition={}, offset={}, eventId={}, type={}",
                Thread.currentThread().getName(),
                record.partition(),
                record.offset(),
                record.value().eventId(),
                record.value().eventType()
        );
    }
}
```

Rebalance sonrasında aynı listener instance'ı farklı partition'lardan kayıt almaya başlayabilir. Uygulama, bir partition'ın sonsuza kadar aynı consumer'da kalacağını varsaymamalıdır.

## 8. Uygulamalı rebalance deneyi

Önce projeyi paketle:

```powershell
.\mvnw.cmd clean package
```

Her uygulama instance'ında tek consumer kullanacağız.

Birinci terminal:

```powershell
java -jar .\target\kafka-lab-0.0.1-SNAPSHOT.jar `
  --server.port=8081 `
  --spring.kafka.listener.concurrency=1 `
  --spring.kafka.consumer.client-id=consumer-a
```

İkinci terminal:

```powershell
java -jar .\target\kafka-lab-0.0.1-SNAPSHOT.jar `
  --server.port=8082 `
  --spring.kafka.listener.concurrency=1 `
  --spring.kafka.consumer.client-id=consumer-b
```

JAR adı farklıysa `target` dizinindeki gerçek adı kullan.

Group dağılımını incele:

```powershell
docker exec kafka-lab /opt/kafka/bin/kafka-consumer-groups.sh `
  --bootstrap-server localhost:9092 `
  --describe `
  --group order-service
```

Yaklaşık olarak şöyle bir dağılım görürsün:

```text
TOPIC         PARTITION  CURRENT-OFFSET  LOG-END-OFFSET  LAG  CONSUMER-ID
order-events  0          ...             ...             0    consumer-a
order-events  1          ...             ...             0    consumer-a
order-events  2          ...             ...             0    consumer-b
```

Deney adımları:

1. `consumer-b` terminalinde `Ctrl+C` ile uygulamayı kapat.
2. Group describe komutunu birkaç saniye sonra tekrar çalıştır.
3. Üç partition'ın da `consumer-a`ya geçtiğini gözlemle.
4. `consumer-b`yi yeniden başlat.
5. Partition'ların yeniden dağıtıldığını gör.

## 9. Uygulama tasarımı açısından sonuçlar

- Listener içinde consumer'a özel, partition taşındığında kaybolacak kalıcı state tutulmamalıdır.
- Uzun süren HTTP ve veritabanı işlemleri `max.poll.interval.ms` hesabına dahil edilmelidir.
- Rebalance ile partition sahipliği kaybedilirse commit girişimi `CommitFailedException` üretebilir.
- İşleme mantığı duplicate kayıtlara dayanıklı olmalıdır.
- Partition sayısından fazla consumer eklemek tüketim paralelliğini artırmaz.
- Graceful shutdown gereksiz timeout beklemesini azaltabilir fakat rebalance yine gerçekleşir.

## Kontrol listesi

- [x] Rebalance'ın partition sahipliğini yeniden dağıttığını biliyorum.
- [x] Rebalance tetikleyicilerini sayabiliyorum.
- [x] Eager ve cooperative yaklaşımı ayırabiliyorum.
- [x] `group.protocol=consumer` ayarının amacını biliyorum.
- [x] Rebalance'ın duplicate teslimle ilişkisini açıklayabiliyorum.
- [x] Partition sayısının aktif consumer paralelliğinin üst sınırı olduğunu biliyorum.

## Kaynaklar

- [Apache Kafka Consumer Rebalance Protocol](https://kafka.apache.org/43/operations/consumer-rebalance-protocol/)
- [Spring Kafka Message Listener Container](https://docs.spring.io/spring-kafka/reference/kafka/receiving-messages/message-listener-container.html)
