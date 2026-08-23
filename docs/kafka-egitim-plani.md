# Apache Kafka + Spring Boot Eğitim Planı

**Son güncelleme:** 23 Ağustos 2026  
**Laboratuvar projesi:** `kafka-lab`  
**Mevcut teknoloji seti:** Apache Kafka 4.3.x (KRaft), Spring Boot, Spring Kafka 4.1, Java record, JSON, Docker Compose

## Durum göstergeleri

- ✅ **Tamamlandı:** Konu anlatıldı ve temel laboratuvarı yapıldı.
- 🟨 **Devam ediyor:** Konu anlatıldı; uygulama, doğrulama veya karar aşaması sürüyor.
- ⬜ **Planlandı:** Henüz başlanmadı.
- ⭐ **Kontrol noktası:** Birden fazla dersin birlikte doğrulandığı uygulama.

## Genel ilerleme

| Durum | Ders sayısı |
|---|---:|
| ✅ Tamamlandı | 7 |
| 🟨 Devam ediyor | 1 |
| ⬜ Planlandı | 22 |
| **Toplam** | **30** |

Yaklaşık ilerleme: **%25**. Bu oran Ders 8'in konu anlatımı tamamlandığı, laboratuvar doğrulamasının sürdüğü kabul edilerek hesaplanmıştır.

> Not: Ders 1–3'ün eski metinleri mevcut konuşma bağlamında bulunamadığı için bu derslerin kapsamı, çalışan projenin Ders 4'e geldiğindeki durumundan geriye doğru çıkarılmıştır. Projede Kafka'nın çalıştırılması, String mesaj gönderme ve Spring Boot producer/consumer akışı tamamlandığı için bu dersler tamamlandı olarak işaretlenmiştir.

---

# Mevcut laboratuvar mimarisi

| Bileşen | Mevcut karar |
|---|---|
| Ana topic | `order-events` |
| Partition sayısı | `3` |
| Kafka key | `orderId` |
| Event kimliği | `eventId` — UUID |
| Consumer group | `order-service` |
| Event modeli | Java `record` + JSON |
| Event sürümü | `schemaVersion` |
| Producer serializer | `DelegatingByTypeSerializer` → JSON veya ham `byte[]` |
| Consumer deserializer | `ErrorHandlingDeserializer` + `JacksonJsonDeserializer` |
| Offset yönetimi | `enable-auto-commit=false`, `AckMode.RECORD` |
| DLT | `order-events-dlt` |
| Retry yaklaşımı | `@RetryableTopic` ile non-blocking retry laboratuvarı sürüyor |
| Retry scheduler | `RetryTopicSchedulerWrapper` + `ThreadPoolTaskScheduler` |

Event sözleşmesi:

```json
{
  "eventId": "4824b83e-69d3-4f70-aab5-c4a5e582e70e",
  "schemaVersion": 1,
  "eventType": "CREATED",
  "orderId": "order-1",
  "occurredAt": "2026-08-23T12:30:00Z"
}
```

Kimliklerin sorumlulukları:

```text
Kafka key = orderId → partition seçimi ve aynı sipariş için ordering
eventId   = UUID    → event kimliği, duplicate tespiti ve idempotency
```

---

# Eğitimin sonunda kazanılacak yetkinlikler

Eğitim tamamlandığında aşağıdakilerin yapılabilmesi hedeflenir:

- Kafka broker, topic, partition, record, offset ve consumer group ilişkisini açıklamak.
- Kafka'yı KRaft modunda yerel ve üretime yakın bir ortamda çalıştırmak.
- Spring Boot ile güvenilir producer ve consumer geliştirmek.
- Uzun ömürlü ve geriye uyumlu event sözleşmeleri tasarlamak.
- Consumer offset, commit, lag, rebalance ve duplicate davranışlarını analiz etmek.
- Blocking retry, non-blocking retry, DLT ve poison pill stratejilerini seçmek.
- Idempotent consumer ve inbox pattern ile duplicate yan etkileri engellemek.
- Transactional outbox ile veritabanı ve Kafka arasındaki dual-write problemini çözmek.
- Avro, Protobuf veya JSON Schema ile Schema Registry kullanmak.
- Partition key, partition sayısı ve paralellik kapasitesini tasarlamak.
- Producer ve consumer performansını ölçerek ayarlamak.
- Retention, compaction, replay ve DLT replay operasyonlarını yönetmek.
- Kafka metrikleri, lag ve hata oranları için gözlemleme ve alarm kurmak.
- TLS, SASL ve ACL ile güvenli bağlantı tasarlamak.
- Testcontainers ile entegrasyon ve hata senaryosu testleri yazmak.
- Üretime uygun, gözlemlenebilir ve dayanıklı event-driven servis geliştirmek.

---

# Modül 1 — Kafka temelleri, kurulum ve ilk çalışan uygulama

## ✅ Ders 1 — Kafka temelleri ve Docker/CLI laboratuvarı

### Öğrenilen konular

- Broker, cluster ve KRaft controller kavramları
- Topic ve partition ilişkisi
- Record key, value, headers, timestamp ve offset
- Partition içi sıralama garantisi
- Producer ve consumer sorumlulukları
- Consumer group ile paralel tüketim
- Kafka'nın kuyruktan farklı olarak kayıtları tüketimden sonra hemen silmemesi
- Retention ve replay fikri
- ZooKeeper olmadan KRaft modu
- Tek node geliştirme ortamı
- Internal ve external listener ayrımı
- Host uygulaması için `localhost:9092`
- Compose ağı içindeki servisler için `kafka:29092`
- Kalıcı Docker volume
- Kafka healthcheck
- Container kullanıcısı ve volume izinleri

### Yapılan hata analizi

- `/tmp/kraft-combined-logs` dizinindeki `AccessDeniedException`
- Resmî image veri dizini olan `/var/lib/kafka/data` kullanımına geçiş
- IDE'nin `healthcheck.test` için verdiği “Single value is expected” uyarısının düzeltilmesi

### Laboratuvar

```powershell
docker compose up -d
docker compose ps
docker compose logs -f kafka

docker exec kafka-lab /opt/kafka/bin/kafka-topics.sh `
  --bootstrap-server localhost:9092 `
  --create --topic orders --partitions 3 --replication-factor 1
```

- Console producer ve consumer ile String kayıt gönderme
- Key, partition ve offset bilgisini terminalde gözlemleme

### Tamamlanma ölçütü

- Broker'ın `healthy` duruma gelmesi
- Host makineden `localhost:9092` bağlantısının kurulması
- Container yeniden başladığında verinin volume içinde korunması
- `orderId`, partition ve ordering ilişkisini açıklayabilmek
- Bir group içinde bir partition'ın neden aynı anda tek consumer'a ait olduğunu açıklayabilmek

---

## ✅ Ders 2 — Spring Boot ile String producer ve consumer

### Öğrenilen konular

- `KafkaTemplate<String, String>` kullanımı
- REST isteğinden Kafka'ya mesaj gönderme
- Kafka key olarak `orderId` kullanma
- Basit `@KafkaListener`
- `ConsumerRecord<String, String>` ile key, partition ve offset okuma
- Aynı key'e ait kayıtların aynı partition'a yönelmesi

### Laboratuvar

```text
key   = order-1
value = CREATED
```

### Tamamlanma ölçütü

- REST endpoint üzerinden String mesaj gönderebilmek
- Consumer'ın mesajı key ve metadata bilgileriyle okuyabilmesi
- Producer ve consumer serializer/deserializer eşleşmesini açıklayabilmek

---

## ✅ Ders 3 — Producer güvenilirliği ve hata yönetimi

### Öğrenilen konular

- `KafkaTemplate.send()` işleminin asenkron olması
- `CompletableFuture<SendResult<...>>`
- Topic, partition ve offset metadata'sını HTTP yanıtında döndürme
- Kafka publish hatasını HTTP `503 Service Unavailable` olarak ele alma
- `acks=all` ile dayanıklılık
- Idempotent producer ve `max.in.flight.requests.per.connection`
- `linger.ms`, `batch.size` ve `compression.type` ile batching
- `request.timeout.ms`, `delivery.timeout.ms` ve `max.block.ms`

### Temel producer ayarları

```yaml
spring:
  kafka:
    producer:
      acks: all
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

### Laboratuvar

- Başarılı publish sonucunda topic, partition ve offset'i HTTP yanıtında görme
- Kafka broker'ı durdurup `KAFKA_PUBLISH_FAILED` ve HTTP `503` davranışını gözlemleme

### Tamamlanma ölçütü

- REST endpoint'in Kafka metadata'sıyla başarılı yanıt vermesi
- Broker erişilemediğinde isteğin yanlışlıkla başarılı görünmemesi
- Dayanıklılık, throughput ve timeout ayarlarının görevlerini ayırabilmek

---

## ⭐ Kontrol noktası 1 — Çalışan temel Kafka hattı

```text
REST request
    ↓
Spring Boot producer
    ↓
orders / partition
    ↓
Spring Boot consumer
```

Kontrol listesi:

- [x] Kafka Docker Compose ile çalışıyor.
- [x] Spring Boot broker'a bağlanıyor.
- [x] Producer mesaj gönderebiliyor.
- [x] Consumer mesajı okuyabiliyor.
- [x] Topic, partition ve offset gözlemlenebiliyor.

---

# Modül 2 — Event sözleşmesi ve consumer mekaniği

## ✅ Ders 4 — Java record ile JSON event sözleşmesi

### Öğrenilen konular

- İlkel String mesajdan tipli JSON event'e geçiş
- `OrderEvent` Java record'u
- `OrderEventType` enum'u
- `eventId`, `schemaVersion`, `orderId` ve `occurredAt`
- Event ile command arasındaki fark
- Event isimlerinin geçmiş zamanda ifade edilmesi
- Kafka type header'larının servisleri Java package adına bağlayabilmesi
- `JacksonJsonSerializer` ve `JacksonJsonDeserializer`
- Consumer'a açıkça varsayılan event tipi verme
- Yeni sözleşme için yeni topic kullanma
- Geriye uyumlu ve uyumsuz sözleşme değişiklikleri

### Laboratuvar

- `order-events` topic'ini oluşturma
- `KafkaTemplate<String, OrderEvent>` ile JSON gönderme
- Ham JSON'u console consumer ile görüntüleme
- Geçersiz enum için HTTP `400` davranışını gözlemleme

### Tamamlanma ölçütü

- Kafka key ile `eventId` arasındaki farkı açıklayabilmek
- Yeni opsiyonel alan eklemenin neden genellikle geriye uyumlu olduğunu açıklayabilmek
- `schemaVersion` alanının Schema Registry olmadığını bilmek

---

## ✅ Ders 5 — Consumer `poll()`, offset, commit ve lag

### Öğrenilen konular

- `@KafkaListener` arkasındaki `poll()` döngüsü
- Consumer group'a katılma ve partition assignment
- Spring Kafka `concurrency`
- Log end offset, consumer position ve committed offset farkı
- Kafka'nın commit sırasında bir sonraki okunacak offset'i saklaması
- Consumer lag hesabı
- Commit'in mesajı silmemesi
- `__consumer_offsets`
- `auto.offset.reset`: `earliest`, `latest`, `none`, `by_duration`
- `AckMode.RECORD`, `BATCH`, `MANUAL`, `MANUAL_IMMEDIATE`
- At-least-once teslim ve duplicate senaryosu
- Consumer içinde kontrolsüz asenkron işlemenin riski
- `max.poll.records`, `max.poll.interval.ms`, `session.timeout.ms`

### Laboratuvar

```powershell
docker exec kafka-lab /opt/kafka/bin/kafka-consumer-groups.sh `
  --bootstrap-server localhost:9092 `
  --describe `
  --group order-service
```

### Tamamlanma ölçütü

- Lag'i log end offset ve committed offset üzerinden hesaplayabilmek
- Commit'in neden “bir daha gelmez” garantisi vermediğini açıklayabilmek
- `max.poll.records × en kötü işlem süresi < max.poll.interval.ms` kontrolünü yapabilmek

---

## ✅ Ders 6 — Consumer rebalancing

### Öğrenilen konular

- Consumer eklenince veya çıkınca partition dağılımının değişmesi
- Crash, graceful shutdown ve `max.poll.interval.ms` kaynaklı rebalance
- Eager ve cooperative rebalance
- Kafka'nın yeni consumer group protocol'ü
- `group.protocol=consumer`
- Broker tarafından yönetilen heartbeat/session timeout yaklaşımı
- Rebalance sırasında duplicate ve `CommitFailedException` riski
- Partition sayısından fazla consumer olduğunda boş consumer oluşması

### Laboratuvar

- Aynı group ile iki Spring Boot instance çalıştırma
- `consumer-a` ve `consumer-b` arasında `2+1` partition dağılımını görme
- Bir consumer'ı kapatıp tüm partition'ların diğerine geçtiğini gözlemleme
- Consumer'ı geri getirip yeni dağılımı gözlemleme

### Tamamlanma ölçütü

- Rebalance tetikleyicilerini sayabilmek
- Listener'ın belirli bir partition'ın kalıcı sahibi olduğunu varsaymaması gerektiğini açıklayabilmek

---

## ⭐ Kontrol noktası 2 — Event sözleşmesi ve consumer davranışı

- [x] JSON event sözleşmesi oluşturuldu.
- [x] Key ve event kimliği ayrıldı.
- [x] Offset ve lag gözlemlendi.
- [x] Manual ve container-managed commit farkı öğrenildi.
- [x] At-least-once ve duplicate riski anlaşıldı.
- [x] Rebalance iki uygulama instance'ı ile incelendi.

---

# Modül 3 — Hata yönetimi ve güvenilir tüketim

## ✅ Ders 7 — Blocking retry, DLT ve poison pill

### Öğrenilen konular

- Geçici ve kalıcı hata ayrımı
- `DefaultErrorHandler`
- `FixedBackOff`
- “İlk deneme + retry sayısı” hesabı
- Retry edilmeyecek exception sınıflandırması
- `DeadLetterPublishingRecoverer`
- DLT publish başarısızsa original kaydın atlanmaması
- DLT topic'inin ana topic kadar partition'a sahip olması
- Deserialization hatasının listener'dan önce oluşması
- `ErrorHandlingDeserializer`
- Poison pill kaydının ham `byte[]` değerini koruma
- `DelegatingByTypeSerializer`
- `KafkaTemplate<String, Object>` generic tipi
- Spring component scan ve generic bean eşleşmesi

### Laboratuvar senaryoları

| `orderId` | Beklenen davranış |
|---|---|
| `order-1` | İlk denemede başarı |
| `retry` | İki blocking retry sonrasında başarı |
| `invalid` | Retry olmadan DLT |
| Bozuk JSON | Listener çağrılmadan DLT |

### Tamamlanma ölçütü

- Kalıcı hatanın neden retry edilmemesi gerektiğini açıklayabilmek
- Poison pill'in partition'ı sonsuza kadar kilitlemesini önlemek
- Normal `OrderEvent` ile ham `byte[]` değerini aynı producer factory üzerinden serialize edebilmek

---

## 🟨 Ders 8 — Non-blocking retry ve `@RetryableTopic`

### Öğrenilen konular

- Blocking ve non-blocking retry farkı
- Başarısız eventin retry topic'ine taşınması
- `@EnableKafkaRetryTopic`
- `@RetryableTopic`
- `@BackOff`
- `@DltHandler`
- `RetryTopicSchedulerWrapper`
- Retry attempt header'ları
- Fixed ve exponential backoff
- Aynı gecikme için tek retry topic kullanımı
- Farklı gecikme katmanları için ayrı retry topic'leri
- Head-of-line blocking
- Non-blocking retry nedeniyle ordering garantisinin kaybedilmesi

### Mevcut laboratuvar kararı

Exponential backoff kullanılırsa:

```text
order-events
order-events-retry-2000
order-events-retry-4000
order-events-retry-8000
order-events-dlt
```

Fixed backoff kullanılırsa Spring Kafka 4.1'de tek retry topic yeterlidir:

```text
order-events
order-events-retry
order-events-dlt
```

### Ders 8'i tamamlamak için kalan kontroller

- [ ] Uygulama scheduler bean'iyle hatasız başlamalı.
- [ ] `retry` eventi retry topic'inden sonra başarılı olmalı.
- [ ] `always-fail` eventi tüm denemelerden sonra DLT'ye gitmeli.
- [ ] `invalid` eventi retry topic'lerine uğramadan DLT'ye gitmeli.
- [ ] `ordering-demo` ile `PAID` eventinin geciken `CREATED` eventini geçtiği görülmeli.
- [ ] Fixed delay seçilirse yalnız bir retry topic oluştuğu doğrulanmalı.

### Tamamlanma ölçütü

- Uzun beklemeler için non-blocking retry'nin neden avantajlı olduğunu açıklayabilmek
- Ordering gereken bir akışta non-blocking retry seçiminin riskini değerlendirebilmek
- Fixed delay için tek, exponential delay için gecikme katmanlı topic stratejisini seçebilmek

---

## ⬜ Ders 9 — Idempotent consumer ve inbox pattern

### Hedefler

- Aynı `eventId` ikinci kez geldiğinde yan etkinin tekrarlanmasını engellemek
- Kafka offset commit ile veritabanı transaction'ının neden atomik olmadığını görmek
- Inbox tablosu ve unique constraint kullanmak

### Tasarım

```sql
CREATE TABLE processed_event (
    event_id UUID PRIMARY KEY,
    consumer_name VARCHAR(100) NOT NULL,
    processed_at TIMESTAMP WITH TIME ZONE NOT NULL
);
```

### Laboratuvar

- PostgreSQL'i Compose'a eklemek
- Business update ve `processed_event` insert işlemini aynı DB transaction'ında yapmak
- Aynı event'i iki kez göndererek ikinci işlemin yan etki üretmediğini göstermek
- DB commit sonrasında, Kafka commit öncesinde crash simülasyonu yapmak

### Tamamlanma ölçütü

- Duplicate delivery gerçekleşse bile business state'in bir kez değişmesi

---

## ⬜ Ders 10 — Veritabanı transaction sınırları

### Hedefler

- `@Transactional` sınırını doğru yere koymak
- Listener, service ve repository sorumluluklarını ayırmak
- DB rollback ile Kafka redelivery ilişkisini görmek
- Optimistic locking ve unique constraint davranışını incelemek

### Laboratuvar

- Sipariş durumunu `CREATED → PAID → SHIPPED` state machine ile saklamak
- Geçersiz state transition için kalıcı hata üretmek
- Transaction rollback sonrasında event'in retry edilmesini gözlemlemek

### Tamamlanma ölçütü

- Business update ile inbox kaydının aynı transaction içinde olması

---

## ⬜ Ders 11 — DLT operasyonu ve güvenli replay

### Hedefler

- DLT'nin “çöp kutusu” olmadığını anlamak
- Exception header'larını analiz etmek
- DLT eventlerini sınıflandırmak
- Düzeltme sonrasında kontrollü replay yapmak

### Laboratuvar

- DLT inspector consumer yazmak
- Replay endpoint veya yönetim komutu geliştirmek
- Orijinal topic, partition, offset ve exception bilgisini audit tablosuna kaydetmek
- Sonsuz `DLT → main → DLT` döngüsünü engellemek

### Tamamlanma ölçütü

- Tek bir DLT kaydını güvenli ve izlenebilir biçimde yeniden işleyebilmek

---

## ⬜ Ders 12 — Transactional outbox pattern

### Hedefler

- “DB'ye yazıldı ama Kafka'ya gönderilemedi” dual-write problemini çözmek
- Business tablo ile outbox kaydını aynı transaction'da yazmak
- Outbox publisher geliştirmek

### Laboratuvar

- `orders` ve `outbox_event` tablolarını oluşturmak
- REST isteğinde doğrudan Kafka'ya yazmak yerine outbox kaydı oluşturmak
- Ayrı publisher ile `NEW → PUBLISHED` akışını uygulamak
- Publisher crash ve duplicate publish senaryosunu test etmek

### Tamamlanma ölçütü

- DB commit edilmiş hiçbir eventin sessizce kaybolmaması
- Duplicate publish'in consumer idempotency ile güvenli olması

---

## ⬜ Ders 13 — Kafka transactions ve exactly-once sınırları

### Hedefler

- Idempotent producer ile transactional producer farkı
- `transactional.id`
- `read_committed` isolation level
- Consume–process–produce transaction'ı
- Exactly-once garantisinin kapsamı
- Harici DB yan etkilerinin neden otomatik olarak exactly-once olmadığı

### Laboratuvar

- Bir input topic'ten tüketip output topic'e transactional üretim yapmak
- Transaction abort ederek output eventinin görünmediğini göstermek
- `read_uncommitted` ve `read_committed` consumer farkını incelemek

### Tamamlanma ölçütü

- Kafka-to-Kafka exactly-once ile DB içeren uçtan uca exactly-once iddiasını ayırabilmek

---

## ⭐ Kontrol noktası 3 — Dayanıklı event işleme

- [ ] Duplicate event yan etkiyi tekrarlamıyor.
- [ ] Kalıcı hata DLT'ye gidiyor.
- [ ] DLT kaydı kontrollü replay edilebiliyor.
- [ ] DB–Kafka dual-write outbox ile çözülüyor.
- [ ] Exactly-once sınırları doğru ifade edilebiliyor.

---

# Modül 4 — Şema yönetimi ve event tasarımı

## ⬜ Ders 14 — Şema formatları ve Schema Registry

### Hedefler

- JSON, JSON Schema, Avro ve Protobuf karşılaştırması
- Şema kimliği ve wire format
- Merkezi Schema Registry'nin rolü
- Compatibility modları: backward, forward, full
- `schemaVersion` alanı ile Registry arasındaki fark

### Laboratuvar

- Local Schema Registry servisi eklemek
- Subject ve version kavramlarını incelemek

### Tamamlanma ölçütü

- Proje ihtiyaçlarına göre şema formatı seçimini gerekçelendirebilmek

---

## ⬜ Ders 15 — Avro ile tipli event üretimi

### Hedefler

- `.avsc` dosyası
- Code generation
- Specific record ve generic record
- Schema ID ile serialize/deserialize

### Laboratuvar

- `OrderEvent` için Avro şeması yazmak
- Maven code generation çalıştırmak
- Avro producer ve consumer geliştirmek

### Tamamlanma ölçütü

- JSON event hattını Avro tabanlı hatta çevirebilmek

---

## ⬜ Ders 16 — Şema evrimi ve compatibility testleri

### Hedefler

- Opsiyonel alan ve default değer
- Alan silme, rename ve tip değişikliği riskleri
- Enum genişletme riski
- Breaking change durumunda yeni topic veya yeni event type kararı

### Laboratuvar

- V1 şemaya alan eklemek
- Compatibility kontrolünü CI içinde çalıştırmak
- Bilinçli uyumsuz değişiklik yaparak build'i kırmak

### Tamamlanma ölçütü

- Şema değişikliği merge edilmeden uyumluluk hatasının yakalanması

---

## ⬜ Ders 17 — Event tasarım kuralları

### Hedefler

- Event notification ve event-carried state transfer
- Domain event ve integration event ayrımı
- Command, event ve query ayrımı
- Event granularity
- PII ve hassas veri minimizasyonu
- Correlation ID, causation ID ve trace ID
- Event metadata standardı

### Laboratuvar

- `OrderCreated`, `PaymentCompleted`, `OrderShipped` sözleşmelerini tasarlamak
- Ortak event envelope hazırlamak

### Tamamlanma ölçütü

- Event sözleşmesinin sahibi, yaşam döngüsü ve geriye uyumluluk politikasını belgelemek

---

## ⬜ Ders 18 — Sürümleme ve migration stratejileri

### Hedefler

- Upcaster/downcaster
- Dual publish ve dual read
- Shadow consumer
- Eski consumer'ların kademeli kaldırılması
- Topic-per-version yaklaşımının avantaj ve maliyetleri

### Laboratuvar

- V1 ve V2 consumer'ı aynı veri üzerinde çalıştırmak
- Migration metrikleri ile eski şema kullanımını ölçmek

### Tamamlanma ölçütü

- Kesintisiz bir V1 → V2 geçiş planı hazırlamak

---

## ⭐ Kontrol noktası 4 — Yönetilen event sözleşmesi

- [ ] Registry üzerinde şema kayıtlı.
- [ ] Compatibility kontrolü CI'da çalışıyor.
- [ ] Event envelope standardı tanımlı.
- [ ] Breaking change migration planı uygulanabiliyor.

---

# Modül 5 — Partition tasarımı, ölçekleme ve performans

## ⬜ Ders 19 — Partition key ve paralellik tasarımı

### Hedefler

- Key hashing ve partition seçimi
- Ordering scope
- Null key davranışı
- Hot key ve hot partition
- Partition sayısının artırılmasının key dağılımına etkisi
- Custom partitioner gerektiren durumlar

### Laboratuvar

- Farklı `orderId` değerlerinin partition dağılımını ölçmek
- Tek bir hot key ile dengesiz yük oluşturmak
- Partition sayısını artırıp key mapping değişimini gözlemlemek

### Tamamlanma ölçütü

- Trafik, ordering ve consumer paralelliğine göre partition key seçebilmek

---

## ⬜ Ders 20 — İleri consumer group yönetimi

### Hedefler

- Cooperative rebalance ayrıntıları
- Static membership ve `group.instance.id`
- Graceful shutdown
- Rolling deployment sırasında rebalance azaltma
- Consumer assignor seçimi

### Laboratuvar

- İki pod benzeri instance ile rolling restart yapmak
- Static membership açık/kapalı rebalance süresini karşılaştırmak

### Tamamlanma ölçütü

- Deployment sırasında gereksiz rebalance ve duplicate riskini azaltmak

---

## ⬜ Ders 21 — Producer performans ayarları

### Hedefler

- `linger.ms`, `batch.size`, `compression.type`
- Throughput ve latency dengesi
- `buffer.memory` ve `max.block.ms`
- `delivery.timeout.ms`, `request.timeout.ms`, retries
- `acks`, idempotence ve `max.in.flight`
- Büyük mesajların maliyeti

### Laboratuvar

- `zstd`, `lz4` ve sıkıştırmasız üretimi karşılaştırmak
- Batch büyüklüğü ve latency ölçmek
- Broker kapalıyken producer timeout davranışını incelemek

### Tamamlanma ölçütü

- Ölçüm sonucuna dayalı producer profili oluşturmak

---

## ⬜ Ders 22 — Consumer performansı ve batch tüketim

### Hedefler

- `fetch.min.bytes`, `fetch.max.wait.ms`
- `max.partition.fetch.bytes`
- `max.poll.records`
- Record ve batch listener karşılaştırması
- Batch hata yönetimi ve `BatchListenerFailedException`
- CPU-bound ve I/O-bound consumer ölçekleme

### Laboratuvar

- Record ve batch tüketimin throughput karşılaştırması
- Batch içindeki belirli kaydın hata vermesi

### Tamamlanma ölçütü

- İş yüküne uygun fetch, poll ve concurrency ayarlarını seçebilmek

---

## ⬜ Ders 23 — Retention, compaction ve replay

### Hedefler

- Time/size based retention
- Delete policy ve compact policy
- Tombstone record
- `min.cleanable.dirty.ratio`
- Offset reset ve replay
- Yeni consumer group ile geçmişi yeniden işleme

### Laboratuvar

- Compacted topic üzerinde aynı key'e birden çok değer yazmak
- Tombstone ile key silme davranışını görmek
- Yeni group ile baştan replay yapmak

### Tamamlanma ölçütü

- Event log ve changelog topic'leri için doğru cleanup policy seçebilmek

---

## ⭐ Kontrol noktası 5 — Kapasite ve performans raporu

- [ ] Partition sayısı gerekçeli biçimde hesaplandı.
- [ ] Hot partition testi yapıldı.
- [ ] Producer throughput/latency ölçüldü.
- [ ] Consumer lag altında kapasite testi yapıldı.
- [ ] Retention ve compaction politikası belgelendi.

---

# Modül 6 — Üretim operasyonları, güvenlik ve test

## ⬜ Ders 24 — Replication, ISR ve dayanıklılık

### Hedefler

- Leader ve follower replica
- Replication factor
- ISR
- `min.insync.replicas`
- `acks=all` ile dayanıklılık ilişkisi
- Unclean leader election riski
- KRaft metadata quorum

### Laboratuvar

- Üç broker'lı yerel cluster kurmak
- Leader broker'ı durdurup failover gözlemlemek
- Yetersiz ISR durumunda producer hatasını incelemek

### Tamamlanma ölçütü

- Broker kaybında veri güvenliği ve erişilebilirlik tercihlerini açıklayabilmek

---

## ⬜ Ders 25 — Gözlemlenebilirlik ve alarm

### Hedefler

- Producer request/error/latency metrikleri
- Consumer lag, poll ve commit metrikleri
- Broker throughput, ISR ve under-replicated partitions
- Micrometer ve Spring Boot Actuator
- JMX exporter
- Trace ID ve event ID ile log korelasyonu

### Laboratuvar

- Prometheus ve Grafana eklemek
- Partition bazlı lag dashboard'u oluşturmak
- DLT oranı ve consumer durmuş alarmı tanımlamak

### Tamamlanma ölçütü

- Consumer çalışıyor görünmesine rağmen mesaj işlemiyorsa alarm üretmek

---

## ⬜ Ders 26 — TLS, SASL ve ACL

### Hedefler

- PLAINTEXT, SSL, SASL_SSL
- Server ve client certificate
- SASL mekanizmaları
- Principal ve ACL
- Least privilege
- Secret yönetimi ve certificate rotation

### Laboratuvar

- TLS bağlantılı broker kurmak
- Producer ve consumer'a ayrı kullanıcı vermek
- Consumer'ın topic'e yazmasını ACL ile engellemek

### Tamamlanma ölçütü

- Servis bazlı minimum Kafka yetkilerini tanımlayabilmek

---

## ⬜ Ders 27 — Deployment ve operasyonel dayanıklılık

### Hedefler

- Kubernetes readiness/liveness yaklaşımı
- Graceful shutdown
- Rolling deployment
- Consumer sayısı ile partition sayısı ilişkisi
- Config değişikliği ve secret rotation
- Topic provisioning sorumluluğu
- Incident runbook

### Laboratuvar

- İki uygulama instance'ı ile rolling restart
- Kontrollü shutdown sırasında in-flight event davranışı
- Broker kesintisi ve yeniden bağlantı testi

### Tamamlanma ölçütü

- Deployment sırasında kayıp olmadan, duplicate'e dayanıklı tüketim yapmak

---

## ⬜ Ders 28 — Kafka entegrasyon testleri

### Hedefler

- Unit test ve integration test sınırı
- Mock producer/consumer kullanım alanı
- Embedded Kafka
- Testcontainers Kafka
- Awaitility ile asenkron doğrulama
- Retry, DLT, duplicate ve rebalance testleri

### Laboratuvar

- Producer → Kafka → consumer uçtan uca testi
- Poison pill'in DLT'ye gittiğini doğrulama
- Aynı `eventId` iki kez geldiğinde DB state'in değişmediğini doğrulama
- Outbox publisher crash testi

### Tamamlanma ölçütü

- Kritik teslim ve hata senaryolarının otomatik testlerde çalışması

---

## ⭐ Kontrol noktası 6 — Production readiness review

- [ ] Üç broker dayanıklılık testi yapıldı.
- [ ] Lag, DLT ve ISR alarmları çalışıyor.
- [ ] TLS/SASL/ACL aktif.
- [ ] Graceful shutdown doğrulandı.
- [ ] Kritik hata senaryoları Testcontainers ile test ediliyor.
- [ ] Operasyon runbook'u mevcut.

---

# Modül 7 — İleri kullanım ve bitirme projesi

## ⬜ Ders 29 — Kafka Streams ve CDC'ye giriş

### Bölüm A — Kafka Streams

- KStream, KTable ve GlobalKTable
- Stateless ve stateful transformation
- Window, aggregation ve join
- State store ve changelog topic
- Exactly-once processing mode

### Bölüm B — CDC

- Change Data Capture fikri
- Debezium ile outbox tablosunu izleme
- Polling publisher ile CDC karşılaştırması
- Snapshot ve schema history

### Laboratuvar

- Sipariş durumlarından günlük sayım üreten Kafka Streams uygulaması
- Outbox tablosunu CDC ile Kafka'ya aktaran alternatif akış

### Tamamlanma ölçütü

- Streams ile event processing ve CDC ile event publishing kullanım alanlarını ayırabilmek

---

## ⬜ Ders 30 — Bitirme projesi: Production-ready Order Platform

### Servisler

```text
Order API
Payment Service
Shipping Service
Notification Service
Analytics / Kafka Streams
```

### Zorunlu teknik özellikler

- `orderId` tabanlı doğru partitioning
- Registry tarafından yönetilen event şemaları
- Transactional outbox
- Idempotent consumer/inbox
- Retry sınıflandırması
- DLT ve kontrollü replay
- Ordering/state transition kontrolü
- PostgreSQL transaction sınırları
- Micrometer metrikleri ve distributed tracing
- TLS/SASL/ACL
- Testcontainers entegrasyon testleri
- Docker Compose geliştirme ortamı
- Deployment ve incident runbook

### Hata senaryoları

- Broker geçici olarak kapalı
- Consumer DB update sonrasında, offset commit öncesinde çöküyor
- Aynı event iki kez geliyor
- Poison pill geliyor
- DLT publish geçici olarak başarısız oluyor
- Rebalance sırasında consumer değişiyor
- Outbox publisher aynı kaydı iki kez yayınlıyor
- Aynı siparişin eventleri yanlış sırada geliyor

### Başarı ölçütü

- Hiçbir hata senaryosunda sessiz veri kaybı olmaması
- Duplicate eventlerin business state'i bozmaması
- Başarısız eventlerin izlenebilir olması
- Sistem geri geldiğinde otomatik veya kontrollü biçimde toparlanması
- Mimari kararların kısa ADR belgeleriyle açıklanması

---

# Şimdiye kadar öğrenilenlerin kontrol listesi

## Kafka temelleri

- [x] Broker, topic, partition ve offset
- [x] Kafka key ve partition seçimi
- [x] Partition içi ordering
- [x] Consumer group ve partition assignment
- [x] Retention ile offset commit arasındaki fark

## Yerel ortam

- [x] KRaft tabanlı Kafka Docker Compose
- [x] Internal/external listener
- [x] Kalıcı Kafka volume
- [x] Healthcheck
- [x] Container volume izin problemi analizi

## Producer

- [x] `KafkaTemplate`
- [x] Asenkron send sonucu
- [x] Topic, partition ve offset metadata'sı
- [x] `acks=all`
- [x] Idempotent producer temel ayarları
- [x] Batching ve compression ayarlarına giriş
- [x] JSON serializer
- [x] Normal nesne ve ham `byte[]` için delegating serializer

## Event sözleşmesi

- [x] Java record ile event
- [x] `eventId` ve Kafka key farkı
- [x] `schemaVersion`
- [x] Event ve command farkı
- [x] Geriye uyumlu değişikliklere giriş
- [ ] Schema Registry
- [ ] Avro/Protobuf/JSON Schema uygulaması

## Consumer

- [x] `poll()` döngüsü
- [x] Position ve committed offset farkı
- [x] Lag hesabı
- [x] AckMode'lar
- [x] At-least-once ve duplicate riski
- [x] `max.poll.records` ve `max.poll.interval.ms`
- [x] Rebalance
- [x] Yeni consumer group protocol
- [ ] Idempotent consumer/inbox

## Hata yönetimi

- [x] Geçici ve kalıcı hata ayrımı
- [x] Blocking retry
- [x] `DefaultErrorHandler`
- [x] `DeadLetterPublishingRecoverer`
- [x] DLT
- [x] Poison pill
- [x] `ErrorHandlingDeserializer`
- [x] Non-blocking retry teorisi
- [x] Tek ve çok retry topic seçiminin nedeni
- [x] Retry scheduler gereksinimi
- [ ] Non-blocking retry laboratuvarının tüm senaryoları
- [ ] Güvenli DLT replay

## Veri tutarlılığı

- [x] Offset commit'in DB transaction garantisi vermediği
- [x] Duplicate oluşabilecek crash penceresi
- [ ] Inbox pattern
- [ ] Transactional outbox
- [ ] Kafka transactions
- [ ] Exactly-once kapsamı

## Production operasyonları

- [ ] Replication ve ISR
- [ ] Performans testi
- [ ] Monitoring ve alarm
- [ ] TLS/SASL/ACL
- [ ] Graceful deployment
- [ ] Testcontainers

---

# Önerilen çalışma yöntemi

Her ders aşağıdaki sırayla ilerlemelidir:

1. **Kavram:** Mekanizma ve garanti sınırları açıklanır.
2. **Yapılandırma:** Yalnızca gerekli ayarlar eklenir.
3. **Normal senaryo:** Başarılı akış çalıştırılır.
4. **Hata enjeksiyonu:** Crash, timeout, duplicate veya bozuk kayıt üretilir.
5. **Kafka gözlemi:** Topic, partition, offset, group ve lag kontrol edilir.
6. **Uygulama gözlemi:** Log, DB state ve metrikler incelenir.
7. **Tamamlanma testi:** Dersin ölçülebilir başarı kriteri doğrulanır.
8. **Kısa not:** Öğrenilen garanti ve trade-off tek paragrafta yazılır.

## Önerilen ritim

- Bir ders: 60–120 dakika
- Her 3–5 ders sonrası kontrol noktası
- Her önemli konuda en az bir başarısızlık senaryosu
- Koddan önce garanti ve failure window analizi
- “Çalıştı” yerine topic, offset, DB state ve metrikle doğrulama

---

# Sıradaki adım

Önce Ders 8 laboratuvarı tamamlanmalıdır:

1. `RetryTopicSchedulerWrapper` ile uygulamayı başlat.
2. Fixed delay kullanılacaksa tek `order-events-retry` topic'ini doğrula.
3. `retry`, `always-fail`, `invalid` ve `ordering-demo` senaryolarını çalıştır.
4. Topic, attempt ve DLT loglarını kaydet.
5. Ordering kaybını gözlemle.

Ardından **Ders 9 — Idempotent consumer ve inbox pattern** konusuna geçilecektir.

---

# Resmî kaynaklar

- [Apache Kafka Documentation](https://kafka.apache.org/documentation/)
- [Spring for Apache Kafka Reference](https://docs.spring.io/spring-kafka/reference/)
- [Spring Kafka Non-Blocking Retries](https://docs.spring.io/spring-kafka/reference/retrytopic.html)
- [Spring Boot Kafka Support](https://docs.spring.io/spring-boot/reference/messaging/kafka.html)
