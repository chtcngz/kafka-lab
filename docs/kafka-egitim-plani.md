# Apache Kafka + Spring Boot Eğitim Planı

**Son güncelleme:** 23 Ağustos 2026
**Laboratuvar projesi:** `kafka-lab`
**Teknoloji seti:** Apache Kafka 4.3.x (KRaft), Spring Boot 4.1, Spring Kafka 4.1, Java 21 record, JSON, Docker Compose

## Durum göstergeleri

- ✅ **Tamamlandı:** Konu anlatıldı, dersin dokümanı yazıldı ve laboratuvarı çalıştırıldı.
- 🟨 **Devam ediyor:** Konu ve kod hazır; laboratuvar doğrulaması sürüyor.
- ⬜ **Planlandı:** Henüz başlanmadı.
- ⭐ **Kontrol noktası:** Birden fazla dersin birlikte doğrulandığı uygulama.
- ➕ **Opsiyonel:** Ana hattın dışında, ihtiyaç hâlinde alınacak ders.

## Genel ilerleme

| Durum | Ders sayısı |
|---|---:|
| ✅ Tamamlandı | 7 |
| 🟨 Devam ediyor | 2 |
| ⬜ Planlandı | 21 |
| ➕ Opsiyonel | 4 |
| **Ana hat toplamı** | **30** |

Yaklaşık ilerleme: **%28**. Ders 8 ve Ders 9'un konu anlatımı, kodu ve dokümanı tamamlanmıştır; ikisinin de canlı broker üzerinde senaryo doğrulaması beklemektedir. Ders 9'un davranışı gerçek PostgreSQL'e karşı koşan testlerle doğrulanmıştır; kalan doğrulama uçtan uca Kafka akışıdır.

---

# Ders dokümanları dizini

| # | Ders | Durum | Doküman |
|---:|---|:---:|---|
| 1 | Kafka temelleri ve Docker/CLI laboratuvarı | ✅ | [kafka-ders-01](kafka-ders-01-temeller-ve-docker.md) |
| 2 | Spring Boot ile String producer ve consumer | ✅ | [kafka-ders-02](kafka-ders-02-spring-boot-string-producer-consumer.md) |
| 3 | Producer güvenilirliği ve hata yönetimi | ✅ | [kafka-ders-03](kafka-ders-03-producer-guvenilirligi-ve-hata-yonetimi.md) |
| 4 | Java record ile JSON event sözleşmesi | ✅ | [kafka-ders-04](kafka-ders-04-java-record-json-event.md) |
| 5 | Consumer `poll()`, offset, commit ve lag | ✅ | [kafka-ders-05](kafka-ders-05-consumer-offset-commit-lag.md) |
| 6 | Consumer rebalancing | ✅ | [kafka-ders-06](kafka-ders-06-consumer-rebalancing.md) |
| 7 | Blocking retry, DLT ve poison pill | ✅ | [kafka-ders-07](kafka-ders-07-blocking-retry-dlt-poison-pill.md) |
| 8 | Non-blocking retry ve `@RetryableTopic` | 🟨 | [kafka-ders-08](kafka-ders-08-non-blocking-retry-retryable-topic.md) |
| 9 | Idempotent consumer ve inbox pattern | 🟨 | [kafka-ders-09](kafka-ders-09-idempotent-consumer-inbox-pattern.md) |
| 10–30 | — | ⬜ | Ders sırası geldiğinde yazılacak |

---

# Proje denetimi — 23 Ağustos 2026

Plan güncellenmeden önce çalışan proje baştan sona incelendi. Aşağıdaki bulgular testle veya framework metadata'sıyla doğrulanmıştır.

## Düzeltilen hatalar

| # | Bulgu | Etki | Durum |
|---:|---|---|---|
| 1 | `listener` bloğu `spring.kafka.consumer` altına girintilenmişti | Spring Boot bu yolu tanımıyor ve **sessizce yok sayıyordu**. Container `AckMode.BATCH` ve `concurrency=1` varsayılanlarına düşmüştü. Ders 5 ve Ders 6 laboratuvarlarının iki temel varsayımı geçersizdi. | ✅ Düzeltildi, regresyon testi eklendi |
| 2 | `application.properties` ve `application.yaml` birlikte duruyordu | İkisi de `spring.application.name` tanımlıyordu. `.properties` daha yüksek önceliğe sahip olduğu için sessiz bir öncelik tuzağı oluşuyordu. | ✅ `.properties` kaldırıldı |
| 3 | `OrderEventType` `infrastructure` paketindeydi | Event sözleşmesi (`OrderEvent`) altyapı paketine bağımlı hâle gelmişti. Ders 4 dokümanı bu tipi `event` paketinde tanımlıyor; kod dokümandan sapmıştı. | ✅ `event` paketine taşındı |
| 4 | `KafkaErrorConfiguration` tamamen yorum satırındaydı | Ders 7'nin blocking retry laboratuvarı tekrar çalıştırılamıyordu; sınıf ölü koddu. | ✅ `blocking-retry` profiline bağlandı ve çalışır hâle getirildi |
| 5 | Testler broker'a bağlanmaya çalışıyordu | `mvn test` 53 saniye sürüyor ve bağlantı hatalarıyla log kirletiyordu. | ✅ `application-test.yaml` eklendi; süre birkaç saniyeye indi |

## Doğrulanan davranışlar

Aşağıdakiler tahmin değil, bu projede ölçülmüş sonuçlardır.

| Konu | Doğrulanan sonuç |
|---|---|
| Retry topic isimleri (exponential) | `order-events-retry-2000`, `-4000`, `-8000` |
| Retry topic ismi (fixed backoff) | Tek topic: `order-events-retry` |
| Consumer group isimleri | Ana group'a da son ek gelir: `order-service-retry-2000`, `order-service-dlt` |
| `@EnableKafkaRetryTopic` | Spring Kafka 4.1'de **zorunlu değil**; yokken `defaultRetryTopicSchedulerWrapper` otomatik sağlanıyor |
| `@RetryableTopic` DLT son eki | `-dlt` (Ders 7'deki `DeadLetterPublishingRecoverer` varsayılanı `.DLT`'den farklı) |
| `dltStrategy` varsayılanı | `ALWAYS_RETRY_ON_ERROR` — DLT handler hata verirse döngü oluşur |
| Producer type header'ları | `spring.json.add.type.headers=false` ayarı `DelegatingByTypeSerializer`'a **iletiliyor**; kapalı |

## Açık kalan riskler

Bunlar hata değil, ilerideki derslerde bilinçli olarak ele alınacak konulardır.

1. **DLT'de poison pill döngüsü.** DLT listener'ı aynı deserializer'ı kullandığı için bozuk kayıt DLT'de de deserialize edilemez ve `ALWAYS_RETRY_ON_ERROR` nedeniyle döngüye girebilir. → Ders 11.
2. ~~**Bellekteki deneme sayacı.**~~ Sayaç Ders 9'da `event_delivery` tablosuna taşındı; restart ve rebalance sonrasında korunuyor. ✅
3. ~~**Idempotency yok.**~~ Ders 9'da inbox tablosu eklendi; aynı `eventId` ikinci kez işlenmiyor. ✅
4. **Tek broker.** `replication-factor=1` ile hiçbir dayanıklılık garantisi yoktur. → Ders 24.
5. **Şema yönetimi yok.** `schemaVersion` bir alandır, Schema Registry değildir. → Ders 14.
6. **Uçtan uca teslim testi yok.** Ders 9 ile veritabanı tarafı gerçek PostgreSQL'e karşı test ediliyor; broker'ı da içeren uçtan uca test hâlâ eksik. → Ders 28.
7. **Inbox tablosu temizlenmiyor.** `processed_event` ve `event_delivery` sonsuza kadar büyür; retention politikası gerekir. → Ders 11.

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
| Event sürümü | `schemaVersion` alanı (Schema Registry yok) |
| Producer serializer | `DelegatingByTypeSerializer` → JSON veya ham `byte[]` |
| Consumer deserializer | `ErrorHandlingDeserializer` + `JacksonJsonDeserializer` |
| Offset yönetimi | `enable-auto-commit=false`, `AckMode.RECORD` |
| Listener concurrency | `3` |
| DLT | `order-events-dlt` |
| Varsayılan retry | `@RetryableTopic`, exponential backoff, non-blocking |
| Alternatif retry | `blocking-retry` profili → `DefaultErrorHandler` |
| Retry scheduler | `RetryTopicSchedulerWrapper` + `ThreadPoolTaskScheduler` (opsiyonel; kontrol için tercih edildi) |
| Veritabanı | PostgreSQL 18 — `docker/docker-compose.yml` içindeki `postgres` servisi |
| Şema yönetimi | Liquibase — `db/changelog/db.changelog-master.yaml`, `ddl-auto=validate` |
| Idempotency | Inbox tablosu `processed_event`, anahtar `(event_id, consumer_name)` |
| Teslim sayacı | `event_delivery` tablosu; iş transaction'ından bağımsız (`REQUIRES_NEW`) |
| İş durumu | `customer_order` tablosu; `handled_event_count` |
| Test veritabanı | Testcontainers + `@ServiceConnection` (gerçek PostgreSQL) |
| Yönetim arayüzü | AKHQ — `http://localhost:8081` |

## Profiller

| Profil | Ne yapar | Nasıl çalıştırılır |
|---|---|---|
| (varsayılan) | Ders 8 — non-blocking retry | `mvn spring-boot:run` |
| `blocking-retry` | Ders 7 — blocking retry + `DefaultErrorHandler` | `mvn spring-boot:run -D"spring-boot.run.profiles=blocking-retry"` |
| `test` | Testlerde listener'ları başlatmaz | `@ActiveProfiles("test")` |

## Kod haritası

Proje hexagonal (ports and adapters) mimaridedir; bağımlılıklar yalnızca içeri
doğru akar: `adapter → application (port) → domain`. Kurallar `CLAUDE.md`
dosyasındadır, `HexagonalArchitectureTests` tarafından doğrulanır.

```text
com.example.kafkalab
├── domain                                Framework'ten bağımsız iş modeli
│   ├── model
│   │   ├── OrderEvent                    Rich domain modeli; işlenebilirlik kararını verir
│   │   ├── OrderEventType                Event tipi (enum)
│   │   ├── OrderId                       Value object; partition anahtarı ve senaryo sahibi
│   │   ├── DeliveryAttempt               Value object; 1 tabanlı teslim denemesi
│   │   ├── CustomerOrder                 Ders 9 — kalıcı iş durumu; sayacı kendisi artırır
│   │   ├── ConsumerName                  Ders 9 — inbox anahtarının tüketici parçası
│   │   └── LabScenario                   Laboratuvarın hata simülasyon kuralı
│   └── exception
│       ├── InvalidOrderEventException    Kalıcı hata
│       └── TemporaryOrderServiceException Geçici hata
├── application
│   ├── port
│   │   ├── in
│   │   │   ├── PublishOrderEventUseCase  REST → event yayınlama sözleşmesi
│   │   │   ├── PublishOrderEventCommand  Use case girdisi (opsiyonel eventId → replay)
│   │   │   └── ProcessOrderEventUseCase  Listener → event işleme sözleşmesi
│   │   └── out
│   │       ├── OrderEventPublisherPort   Dış dünyaya yayınlama sözleşmesi
│   │       ├── PublishReceipt            topic/partition/offset makbuzu
│   │       ├── OrderEventPublishFailedException
│   │       ├── ProcessedEventPort        Ders 9 — inbox sözleşmesi
│   │       ├── DeliveryLogPort           Ders 9 — kalıcı teslim sayacı sözleşmesi
│   │       └── CustomerOrderRepositoryPort  Ders 9 — iş durumu sözleşmesi
│   └── service
│       ├── PublishOrderEventService      Eventi üretir, porta verir
│       └── ProcessOrderEventService      Ders 9 — idempotency guard + iş, tek transaction
├── adapter
│   ├── in
│   │   ├── web
│   │   │   ├── OrderEventController      REST → use case
│   │   │   └── PublishResponse           HTTP yanıt sözleşmesi
│   │   └── messaging
│   │       ├── OrderEventConsumer               Ders 8 listener'ı
│   │       └── BlockingRetryOrderEventConsumer  Ders 7 listener'ı
│   ├── out
│   │   ├── messaging
│   │   │   └── KafkaOrderEventPublisher  Outbound port'un Kafka uygulaması
│   │   └── persistence                   Ders 9 — JPA entity'leri ve adapter'lar
│   │       ├── EventConsumerKey          (event_id, consumer_name) bileşik anahtarı
│   │       ├── ProcessedEventEntity      Inbox satırı; Persistable ile INSERT zorlar
│   │       ├── EventDeliveryEntity       Teslim sayacı satırı
│   │       ├── CustomerOrderEntity       İş durumu satırı; domain modeli DEĞİLDİR
│   │       └── ...PersistenceAdapter     Üç outbound port'un uygulaması
│   └── messaging
│       ├── OrderEventMessage             Kafka JSON sözleşmesi (wire format)
│       └── OrderEventTopics              Topic ve consumer group adları
└── configuration
    ├── EventProcessingConfiguration      Ders 9 — ConsumerName bean'i (inbox kimliği)
    ├── KafkaErrorConfiguration           Ders 7 — DefaultErrorHandler (blocking-retry profili)
    ├── KafkaProducerConfiguration        DelegatingByTypeSerializer + KafkaTemplate
    ├── KafkaRetryConfiguration           Ders 8 — retry topic altyapısı ve scheduler
    └── KafkaTopicConfiguration           order-events ve order-events-dlt
```

Veritabanı şeması:

```text
src/main/resources/db/changelog
├── db.changelog-master.yaml              Yalnızca include listesi
└── changes
    ├── 0001-processed-event.yaml         Inbox tablosu
    ├── 0002-event-delivery.yaml          Kalıcı teslim sayacı
    └── 0003-customer-order.yaml          Ölçülebilir iş durumu
```

## Event sözleşmesi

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
- Yapılandırma hatalarını sessizce kabul etmek yerine testle yakalamak.
- Üretime uygun, gözlemlenebilir ve dayanıklı event-driven servis geliştirmek.

---

# Modül 1 — Kafka temelleri, kurulum ve ilk çalışan uygulama

## ✅ Ders 1 — Kafka temelleri ve Docker/CLI laboratuvarı

📄 [kafka-ders-01-temeller-ve-docker.md](kafka-ders-01-temeller-ve-docker.md)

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
docker compose -f docker/docker-compose.yml up -d
docker compose -f docker/docker-compose.yml ps
docker compose -f docker/docker-compose.yml logs -f kafka

docker exec kafka-lab /opt/kafka/bin/kafka-topics.sh `
  --bootstrap-server localhost:9092 `
  --create --topic orders --partitions 3 --replication-factor 1
```

- Console producer ve consumer ile String kayıt gönderme
- Key, partition ve offset bilgisini terminalde gözlemleme

### ➕ Eklenmesi gereken bölüm — AKHQ

Compose dosyasında AKHQ servisi tanımlı olmasına rağmen ders metninde hiç anlatılmıyor. Eklenmesi gerekenler:

- `http://localhost:8081` üzerinden arayüze erişmek
- Topic listesi, partition dağılımı ve mesaj içeriğini görüntülemek
- Consumer group lag'ini arayüzden okumak ve CLI çıktısıyla karşılaştırmak
- AKHQ'nun Compose ağı içinden `kafka:29092` ile bağlanmasının nedeni — Ders 1'deki internal/external listener ayrımının somut örneği
- Arayüzün CLI'ın yerini almadığı: replay, offset reset ve ACL işlemlerinde CLI'a dönülmesi

### Tamamlanma ölçütü

- Broker'ın `healthy` duruma gelmesi
- Host makineden `localhost:9092` bağlantısının kurulması
- Container yeniden başladığında verinin volume içinde korunması
- `orderId`, partition ve ordering ilişkisini açıklayabilmek
- Bir group içinde bir partition'ın neden aynı anda tek consumer'a ait olduğunu açıklayabilmek
- Aynı bilgiyi hem CLI'dan hem AKHQ'dan okuyabilmek

---

## ✅ Ders 2 — Spring Boot ile String producer ve consumer

📄 [kafka-ders-02-spring-boot-string-producer-consumer.md](kafka-ders-02-spring-boot-string-producer-consumer.md)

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

📄 [kafka-ders-03-producer-guvenilirligi-ve-hata-yonetimi.md](kafka-ders-03-producer-guvenilirligi-ve-hata-yonetimi.md)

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

📄 [kafka-ders-04-java-record-json-event.md](kafka-ders-04-java-record-json-event.md)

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

📄 [kafka-ders-05-consumer-offset-commit-lag.md](kafka-ders-05-consumer-offset-commit-lag.md)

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

### ⚠️ Denetim notu

Bu dersin laboratuvarı `AckMode.RECORD` ve `concurrency: 3` varsayımına dayanır. Denetimde bu ayarların `application.yaml` içinde yanlış seviyede olduğu ve **Spring Boot tarafından sessizce yok sayıldığı** tespit edildi; container gerçekte `AckMode.BATCH` ve `concurrency=1` ile çalışıyordu. Ayarlar düzeltildi ve `KafkaListenerContainerConfigurationTests` ile korumaya alındı. Ayrıntı için [Ek A](#ek-a--spring-boot--kafka-yapılandırma-tuzakları).

### Tamamlanma ölçütü

- Lag'i log end offset ve committed offset üzerinden hesaplayabilmek
- Commit'in neden “bir daha gelmez” garantisi vermediğini açıklayabilmek
- `max.poll.records × en kötü işlem süresi < max.poll.interval.ms` kontrolünü yapabilmek
- Yapılandırmanın gerçekten uygulandığını log veya testle doğrulayabilmek

---

## ✅ Ders 6 — Consumer rebalancing

📄 [kafka-ders-06-consumer-rebalancing.md](kafka-ders-06-consumer-rebalancing.md)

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
- [x] Listener yapılandırmasının gerçekten uygulandığı testle doğrulandı.

---

# Modül 3 — Hata yönetimi ve güvenilir tüketim

## ✅ Ders 7 — Blocking retry, DLT ve poison pill

📄 [kafka-ders-07-blocking-retry-dlt-poison-pill.md](kafka-ders-07-blocking-retry-dlt-poison-pill.md)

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

`blocking-retry` profili ile çalıştırılır:

```powershell
mvn spring-boot:run -D"spring-boot.run.profiles=blocking-retry"
```

| `orderId` | Beklenen davranış |
|---|---|
| `order-1` | İlk denemede başarı |
| `retry` | İki blocking retry sonrasında başarı |
| `always-fail` | Üç denemeden sonra DLT |
| `invalid` | Retry olmadan DLT |
| Bozuk JSON | Listener çağrılmadan DLT |

### Tamamlanma ölçütü

- Kalıcı hatanın neden retry edilmemesi gerektiğini açıklayabilmek
- Poison pill'in partition'ı sonsuza kadar kilitlemesini önlemek
- Normal `OrderEvent` ile ham `byte[]` değerini aynı producer factory üzerinden serialize edebilmek

---

## 🟨 Ders 8 — Non-blocking retry ve `@RetryableTopic`

📄 [kafka-ders-08-non-blocking-retry-retryable-topic.md](kafka-ders-08-non-blocking-retry-retryable-topic.md)

### Öğrenilen konular

- Blocking ve non-blocking retry farkı, head-of-line blocking
- Başarısız eventin retry topic'ine taşınması
- `@EnableKafkaRetryTopic` ve `@RetryableTopic`
- `@BackOff` ve `@DltHandler`
- `RetryTopicSchedulerWrapper`
- Retry attempt header'ları
- Fixed ve exponential backoff
- Topic ve consumer group isimlendirmesi
- Non-blocking retry nedeniyle ordering garantisinin kaybedilmesi
- `dltStrategy` ve DLT döngü riski

### Doğrulanmış topic yapısı

Exponential backoff (`delay=2000, multiplier=2.0, maxDelay=8000`, `attempts=4`):

```text
order-events
order-events-retry-2000
order-events-retry-4000
order-events-retry-8000
order-events-dlt
```

Fixed backoff (`delay=2000`, multiplier yok):

```text
order-events
order-events-retry
order-events-dlt
```

Consumer group'lar da aynı son ekleri alır: `order-service`, `order-service-retry-2000`, `order-service-dlt`.

### Ders 8'i tamamlamak için kalan kontroller

Bu adımlar çalışan bir broker gerektirir:

- [ ] Beş topic'in oluştuğu `kafka-topics.sh --list` ile doğrulanmalı.
- [ ] `retry` eventi retry topic'inden sonra başarılı olmalı.
- [ ] `always-fail` eventi dört denemeden sonra DLT'ye gitmeli.
- [ ] `invalid` eventi retry topic'lerine uğramadan DLT'ye gitmeli.
- [ ] `ordering-demo` ile `PAID` eventinin geciken `CREATED` eventini geçtiği görülmeli.
- [ ] Fixed delay seçilirse yalnız bir retry topic oluştuğu doğrulanmalı.
- [ ] Retry consumer group'larının lag'i ayrı ayrı incelenmeli.
- [ ] `blocking-retry` profiliyle aynı senaryolar çalıştırılıp loglar karşılaştırılmalı.

### Tamamlanma ölçütü

- Uzun beklemeler için non-blocking retry'nin neden avantajlı olduğunu açıklayabilmek
- Ordering gereken bir akışta non-blocking retry seçiminin riskini değerlendirebilmek
- Fixed delay için tek, exponential delay için gecikme katmanlı topic stratejisini seçebilmek
- Retry ve DLT akışını yalnızca ana consumer group'a bakarak izlemenin neden yetersiz olduğunu açıklayabilmek

---

## 🟨 Ders 9 — Idempotent consumer ve inbox pattern

📄 [kafka-ders-09-idempotent-consumer-inbox-pattern.md](kafka-ders-09-idempotent-consumer-inbox-pattern.md)

### Öğrenilen konular

- "En az bir kez" teslimin duplicate kaynakları
- Offset commit ile DB transaction'ının neden atomik olmadığı (dual write)
- Idempotency anahtarı olarak `eventId`; `orderId` neden uygun değil
- Inbox pattern: guard → iş → damga, tek transaction
- Birincil anahtar kısıtının uygulama kodundan daha güvenilir olması
- Liquibase changelog düzeni ve `ddl-auto=validate`
- JPA entity'sinin domain modelinden ayrı tutulması
- Farklı transaction ömrü → farklı tablo (`processed_event` ve `event_delivery`)
- `REQUIRES_NEW` ile iş transaction'ından bağımsız sayaç
- Testcontainers + `@ServiceConnection` ile gerçek PostgreSQL'e karşı test

### Uygulanan tasarım

```sql
CREATE TABLE processed_event (
    event_id      UUID                     NOT NULL,
    consumer_name VARCHAR(100)             NOT NULL,
    processed_at  TIMESTAMP WITH TIME ZONE NOT NULL,
    CONSTRAINT pk_processed_event PRIMARY KEY (event_id, consumer_name)
);
```

Birincil anahtar planın ilk taslağındaki gibi yalnız `event_id` değil, `(event_id, consumer_name)` çiftidir: `consumer_name` sütunu zaten "hangi tüketici" sorusunu yanıtlıyorsa anahtarın parçası olmalıdır; aksi hâlde ikinci bir mantıksal tüketici eklendiği gün aynı eventi işleyemez.

İki tablo daha eklendi:

```sql
CREATE TABLE event_delivery (      -- kalıcı teslim sayacı (Ders 7'nin bellekteki sayacı)
    event_id UUID, consumer_name VARCHAR(100),
    attempt_count INTEGER NOT NULL,
    first_seen_at TIMESTAMPTZ NOT NULL, last_seen_at TIMESTAMPTZ NOT NULL,
    PRIMARY KEY (event_id, consumer_name)
);

CREATE TABLE customer_order (      -- ölçülebilir iş durumu
    order_id VARCHAR(100) PRIMARY KEY,
    handled_event_count INTEGER NOT NULL,
    last_event_type VARCHAR(30) NOT NULL,
    last_event_at TIMESTAMPTZ NOT NULL
);
```

### Doğrulanmış davranışlar

Gerçek PostgreSQL'e karşı koşan `OrderEventInboxPersistenceTest` ile ölçüldü:

| Konu | Doğrulanan sonuç |
|---|---|
| Duplicate teslimat | `handled_event_count` bir kez artıyor, `processed_event` tek satır |
| Başarısız işleme | İş güncellemesi ve damga birlikte geri alınıyor |
| Birincil anahtar kısıtı | Aynı damganın ikinci yazımı `DataIntegrityViolationException` |
| Teslim sayacı | İş transaction'ı geri alınsa da artmış kalıyor (`REQUIRES_NEW`) |
| Tüketici ayrımı | Aynı event farklı `consumer_name` için ayrı damga taşıyor |
| Liquibase | Üç changeset uygulanıyor, `ddl-auto=validate` şemayı onaylıyor |

### Ders 9'u tamamlamak için kalan kontroller

Bu adımlar çalışan bir broker gerektirir:

- [ ] Aynı `eventId` REST ile ikinci kez gönderildiğinde "Duplicate event atlandı" logu görülmeli.
- [ ] Offset `--to-earliest` ile geri alınıp uygulama yeniden başlatıldığında `customer_order` değişmemeli.
- [ ] `always-fail` eventinden sonra `customer_order` ve `processed_event` boş kalmalı.
- [ ] `blocking-retry` profilinde uygulama yeniden başlatılsa da `event_delivery.attempt_count` devam etmeli.
- [ ] Non-blocking retry ile başarılı olan bir event, aynı kimlikle tekrar gönderildiğinde retry topic'lerine hiç uğramamalı.
- [ ] `docker compose` ile ayağa kalkan PostgreSQL'de üç changeset'in uygulandığı `databasechangelog` ile doğrulanmalı.

### Tamamlanma ölçütü

- Duplicate delivery gerçekleşse bile business state'in bir kez değişmesi
- İş güncellemesi ile inbox damgasının aynı transaction'da olduğunu gösterebilmek
- Doğruluğun uygulama kodunda değil veritabanı kısıtında durduğunu açıklayabilmek

---

## ⬜ Ders 10 — Veritabanı transaction sınırları

### Hedefler

- `@Transactional` sınırını doğru yere koymak
- Listener, service ve repository sorumluluklarını ayırmak
- DB rollback ile Kafka redelivery ilişkisini görmek
- Optimistic locking ve unique constraint davranışını incelemek
- Non-blocking retry nedeniyle bozulan sırayı state machine ile telafi etmek

### Laboratuvar

- Sipariş durumunu `CREATED → PAID → SHIPPED` state machine ile saklamak (Ders 9'un `customer_order` tablosuna yeni bir changeset ile `status` sütunu eklenir)
- Geçersiz state transition için kalıcı hata üretmek
- Transaction rollback sonrasında event'in retry edilmesini gözlemlemek
- Ders 8'deki `ordering-demo` senaryosunu tekrarlayıp state machine'in `PAID`'i erken kabul etmediğini doğrulamak

### Tamamlanma ölçütü

- Business update ile inbox kaydının aynı transaction içinde olması
- Sıra dışı gelen eventin sessizce kabul edilmemesi

---

## ⬜ Ders 11 — DLT operasyonu ve güvenli replay

### Hedefler

- DLT'nin “çöp kutusu” olmadığını anlamak
- Exception header'larını analiz etmek
- DLT eventlerini sınıflandırmak
- Düzeltme sonrasında kontrollü replay yapmak
- Poison pill'in DLT'de yeniden deserialize edilme döngüsünü kırmak

### Laboratuvar

- DLT inspector consumer yazmak — ham `byte[]` okuyan ayrı container factory ile
- `dltStrategy = FAIL_ON_ERROR` davranışını denemek
- Replay endpoint veya yönetim komutu geliştirmek
- Orijinal topic, partition, offset ve exception bilgisini audit tablosuna kaydetmek
- Sonsuz `DLT → main → DLT` döngüsünü engellemek

### Tamamlanma ölçütü

- Tek bir DLT kaydını güvenli ve izlenebilir biçimde yeniden işleyebilmek
- Bozuk kaydın DLT consumer'ını kilitlememesi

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
- [ ] Bozuk kayıt DLT consumer'ını kilitlemiyor.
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

- Local Schema Registry servisi eklemek — Apache Kafka image'ı Registry içermez; Confluent Schema Registry veya Apicurio Registry container'ı Compose'a eklenmelidir
- Subject ve version kavramlarını incelemek
- Aynı topic için key ve value subject'lerini ayırmak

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
- Aynı laboratuvarda JSON ve Avro hattını yan yana çalıştırıp payload boyutlarını karşılaştırmak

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
- Mevcut `OrderEvent` record'unu bu envelope'a taşımak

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
- Partition sayısının maliyeti: broker dosya tanıtıcıları, metadata ve rebalance süresi

### Laboratuvar

- Farklı `orderId` değerlerinin partition dağılımını ölçmek
- Tek bir hot key ile dengesiz yük oluşturmak
- Partition sayısını artırıp key mapping değişimini gözlemlemek
- Retry topic'lerinin partition sayısının ana topic ile eşleşmesinin neden önemli olduğunu doğrulamak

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
- `AckMode.RECORD` ile `AckMode.BATCH` arasındaki commit sıklığı farkını ölçmek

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
- Retry ve DLT topic'leri için ayrı retention politikası

### Laboratuvar

- Compacted topic üzerinde aynı key'e birden çok değer yazmak
- Tombstone ile key silme davranışını görmek
- Yeni group ile baştan replay yapmak
- DLT'ye uzun, retry topic'lerine kısa retention vermek ve gerekçesini yazmak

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
- `replication-factor=1` olan mevcut laboratuvarın hangi senaryolarda veri kaybettiğini göstermek

### Tamamlanma ölçütü

- Broker kaybında veri güvenliği ve erişilebilirlik tercihlerini açıklayabilmek

---

## ⬜ Ders 25 — Gözlemlenebilirlik ve alarm

### Hedefler

- Producer request/error/latency metrikleri
- Consumer lag, poll ve commit metrikleri
- Broker throughput, ISR ve under-replicated partitions
- Micrometer ve Spring Boot Actuator
- `spring.kafka.listener.observation-enabled` ile Micrometer Observation
- Trace ID'nin Kafka header'ları üzerinden producer'dan consumer'a taşınması
- JMX exporter
- Trace ID ve event ID ile log korelasyonu

### Laboratuvar

- Prometheus ve Grafana eklemek
- Partition bazlı lag dashboard'u oluşturmak
- **Retry ve DLT consumer group'larını da dashboard'a eklemek** — ana group'un lag'i sıfırken retry topic'lerinde birikme olabilir
- DLT oranı ve consumer durmuş alarmı tanımlamak
- Bir isteği REST'ten DLT'ye kadar tek trace ID ile izlemek

### Tamamlanma ölçütü

- Consumer çalışıyor görünmesine rağmen mesaj işlemiyorsa alarm üretmek
- Retry akışındaki birikmenin ana lag metriğinde görünmediğini bilmek

---

## ⬜ Ders 26 — TLS, SASL ve ACL

### Hedefler

- PLAINTEXT, SSL, SASL_SSL
- Server ve client certificate
- SASL mekanizmaları
- Principal ve ACL
- Least privilege
- Secret yönetimi ve certificate rotation
- Spring Boot SSL bundle desteği (`spring.kafka.ssl.bundle`)
- Client ve user quota'ları ile gürültülü komşu koruması

### Laboratuvar

- TLS bağlantılı broker kurmak
- Producer ve consumer'a ayrı kullanıcı vermek
- Consumer'ın topic'e yazmasını ACL ile engellemek
- Retry ve DLT topic'leri için gereken ACL'leri listelemek — non-blocking retry consumer'ın da **yazma** yetkisi gerektirir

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
- `KafkaListenerEndpointRegistry` ile listener'ı çalışma anında durdurma/başlatma
- Container `pause()` / `resume()` ile geçici baskı azaltma
- Incident runbook

### Laboratuvar

- İki uygulama instance'ı ile rolling restart
- Kontrollü shutdown sırasında in-flight event davranışı
- Broker kesintisi ve yeniden bağlantı testi
- Bağımlı servis çöktüğünde consumer'ı Actuator endpoint'i ile durdurup lag'in kontrollü büyümesini izlemek

### Tamamlanma ölçütü

- Deployment sırasında kayıp olmadan, duplicate'e dayanıklı tüketim yapmak
- Olay anında tüketimi durdurup güvenle geri başlatabilmek

---

## ⬜ Ders 28 — Kafka entegrasyon testleri

### Hedefler

- Unit test ve integration test sınırı
- Mock producer/consumer kullanım alanı
- Embedded Kafka
- Testcontainers Kafka ve `@ServiceConnection`
- Awaitility ile asenkron doğrulama
- Retry, DLT, duplicate ve rebalance testleri
- Yapılandırmanın kendisini test etmek

### Laboratuvar

- Producer → Kafka → consumer uçtan uca testi
- Poison pill'in DLT'ye gittiğini doğrulama
- `always-fail` eventinin dört denemeden sonra DLT'ye ulaştığını doğrulama
- Aynı `eventId` iki kez geldiğinde DB state'in değişmediğini doğrulama
- Outbox publisher crash testi
- Mevcut `KafkaListenerContainerConfigurationTests` ve `KafkaRetryStrategyProfileTests`'i temel alarak yapılandırma testlerini genişletmek

### Mevcut durum

Projede şu testler bulunuyor:

| Test | Neyi korur |
|---|---|
| `KafkaLabApplicationTests` | Context'in ayağa kalkması |
| `KafkaListenerContainerConfigurationTests` | `AckMode.RECORD` ve `concurrency=3` ayarlarının gerçekten uygulanması |
| `KafkaRetryStrategyProfileTests` | Ders 7 ve Ders 8 profillerinin doğru listener ve topic setini üretmesi |

Testler broker gerektirmez; `test` profili listener container'larını başlatmaz.

### Tamamlanma ölçütü

- Kritik teslim ve hata senaryolarının otomatik testlerde çalışması
- Sessizce yok sayılan bir yapılandırma hatasının testte kırmızı vermesi

---

## ⭐ Kontrol noktası 6 — Production readiness review

- [ ] Üç broker dayanıklılık testi yapıldı.
- [ ] Lag, DLT ve ISR alarmları çalışıyor.
- [ ] Retry topic'leri de izleniyor.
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

### Bölüm B — Kafka Connect ve CDC

- Kafka Connect mimarisi: source ve sink connector, worker, converter
- Kod yazmadan entegrasyon ile uygulama içi producer/consumer arasındaki tercih
- Change Data Capture fikri
- Debezium ile outbox tablosunu izleme
- Polling publisher ile CDC karşılaştırması
- Snapshot ve schema history

### Laboratuvar

- Sipariş durumlarından günlük sayım üreten Kafka Streams uygulaması
- Outbox tablosunu CDC ile Kafka'ya aktaran alternatif akış
- Ders 12'deki polling publisher ile CDC yaklaşımının gecikme ve yük karşılaştırması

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

# Modül 8 — Opsiyonel derinleşme

Bu modül ana hattın parçası değildir. Ana hat tamamlandıktan sonra ihtiyaç duyulan konular seçilerek alınır. Ders numaraları mevcut doküman numaralandırmasını bozmamak için 31'den başlar.

## ➕ Ders 31 — Share group ve kuyruk semantiği

Apache Kafka 4.x ile gelen share group özelliği, bir topic'i klasik kuyruk gibi tüketmeyi mümkün kılar: partition sahipliği yerine kayıt bazlı dağıtım ve tekil onay.

### Hedefler

- Consumer group ile share group arasındaki temel fark
- Partition sayısının artık paralellik üst sınırı olmaktan çıkması
- Kayıt bazlı acknowledge ve teslim sayacı
- Sıralama garantisinin bulunmaması
- Hangi iş yükünün kuyruk semantiğine uygun olduğu

### Laboratuvar

- Aynı topic'i hem consumer group hem share group ile tüketmek
- Partition sayısından fazla tüketici çalıştırıp iş dağılımını gözlemlemek

### Not

Bu özelliğin olgunluk durumu Kafka sürümüne göre değişir. Laboratuvara başlamadan önce kullanılan sürümün resmî dokümantasyonundan durumu doğrulayın.

---

## ➕ Ders 32 — Tiered storage ve uzun retention

### Hedefler

- Yerel disk ile uzak katman ayrımı
- Uzun retention'ın maliyet etkisi
- Replay senaryolarında uzak katmanın gecikmesi
- Hangi topic'lerin tiered storage'a uygun olduğu

---

## ➕ Ders 33 — Multi-cluster, geo-replication ve DR

### Hedefler

- MirrorMaker 2 ile cluster'lar arası replikasyon
- Active-active ve active-passive topoloji
- Offset translation problemi
- RTO ve RPO hedefleri
- Failover tatbikatı

---

## ➕ Ders 34 — Event-driven mimari desenleri

### Hedefler

- Saga ve process manager
- Choreography ve orchestration karşılaştırması
- CQRS ve read model besleme
- Event sourcing ile event-driven entegrasyon farkı
- Servis sınırlarını event akışına göre çizmek

---

# Ek A — Spring Boot + Kafka yapılandırma tuzakları

Bu ekteki maddeler bu projede gerçekten yaşandı. Ortak özellikleri, **hata vermeden yanlış çalışmalarıdır**.

## A.1 Yanlış seviyedeki ayar sessizce yok sayılır

```yaml
# YANLIŞ — spring.kafka.consumer.listener diye bir yol yoktur
spring:
  kafka:
    consumer:
      group-id: order-service
      listener:
        concurrency: 3
        ack-mode: record
```

```yaml
# DOĞRU
spring:
  kafka:
    consumer:
      group-id: order-service

    listener:
      concurrency: 3
      ack-mode: record
```

Spring Boot bilinmeyen alanları varsayılan olarak yok sayar. Uygulama hatasız açılır, log'da uyarı çıkmaz, ancak container `AckMode.BATCH` ve `concurrency=1` ile çalışır. Ders 5 ve Ders 6 laboratuvarlarının dayandığı iki varsayım da böylece sessizce geçersiz olmuştu.

**Nasıl fark edilir?**

- `spring.kafka.listener.log-container-config=true` ile container yapılandırmasını log'a bastırmak
- Actuator `/actuator/configprops` ve `/actuator/env` uçlarını incelemek
- IDE'nin YAML tamamlaması — bilinen anahtarlar önerilir, uydurma anahtarlar önerilmez
- **En güvenilir yol:** yapılandırmanın sonucunu test etmek

```java
@SpringBootTest
@ActiveProfiles("test")
class KafkaListenerContainerConfigurationTests {

    @Autowired
    private KafkaListenerEndpointRegistry registry;

    @Test
    void anaListenerRecordAckModeVeUcThreadIleCalisir() {
        ConcurrentMessageListenerContainer<?, ?> container = mainTopicContainer();

        assertThat(container.getContainerProperties().getAckMode())
                .isEqualTo(ContainerProperties.AckMode.RECORD);
        assertThat(container.getConcurrency()).isEqualTo(3);
    }
}
```

Kural: **bir ayara laboratuvarın sonucu bağlıysa, o ayarı test edin.**

## A.2 `application.properties` ve `application.yaml` birlikte durmamalı

İkisi de aynı dizinde bulunduğunda ikisi de yüklenir ve `.properties` daha yüksek önceliğe sahiptir. Aynı anahtar iki dosyada tanımlıysa hangisinin kazandığı ilk bakışta görünmez. Projede tek bir format seçin.

## A.3 `src/test/resources/application.yaml` ana yapılandırmayı gölgeler

`classpath:/application.yaml` tek bir kaynağa çözümlenir ve test classpath'i önce gelir. Test kaynaklarına aynı adla dosya koyarsanız `src/main/resources/application.yaml` **hiç yüklenmez**; bootstrap-servers, consumer ve listener ayarlarının tamamı kaybolur.

Doğru yaklaşım, test ayarlarını profil dosyasına koymaktır:

```text
src/test/resources/application-test.yaml   +  @ActiveProfiles("test")
```

Böylece ana yapılandırma yüklenir, test dosyası yalnızca üzerine yazdığı anahtarları değiştirir.

## A.4 `target/` altındaki eski kaynaklar temizlenmez

Maven, kaynak dosyayı yeniden adlandırdığınızda `target/classes` veya `target/test-classes` altındaki eski kopyayı silmez. Yapılandırmayı değiştirdiğiniz hâlde davranış değişmiyorsa:

```powershell
mvn clean test
```

Bu proje geliştirilirken yeniden adlandırılmış bir test dosyasının eski kopyası tam olarak bu şekilde bir testin yanlış kırmızı vermesine yol açtı.

## A.5 YAML'de nokta içeren Kafka ayarları

Kafka'nın kendi ayarları Spring'in relaxed binding kurallarına uymaz. `properties` bloğu altında köşeli parantezli ve tırnaklı yazım gerekir:

```yaml
properties:
  "[max.poll.records]": 100
  "[spring.json.trusted.packages]": com.example.kafkalab.adapter.messaging
```

Tırnak veya köşeli parantez unutulursa anahtar `max` → `poll` → `records` şeklinde iç içe map'e dönüşür ve Kafka'ya hiç ulaşmaz.

## A.6 Elle oluşturulan serializer'lar ve `spring.json.*` ayarları

`DefaultKafkaProducerFactory`, kendisine örnek olarak verilen serializer'ları varsayılan olarak yapılandırır (`configureSerializers = true`) ve `DelegatingByTypeSerializer` bu çağrıyı tüm delegelerine iletir. Bu nedenle `spring.json.add.type.headers=false` ayarı, elle kurulmuş `JacksonJsonSerializer` örneğine de uygulanır.

Yine de kritik bir davranışı yalnızca bu zincire dayandırmak yerine, üretilen kaydın header'larını bir kez CLI ile doğrulamak iyi bir alışkanlıktır:

```powershell
docker exec kafka-lab /opt/kafka/bin/kafka-console-consumer.sh `
  --bootstrap-server localhost:9092 --topic order-events `
  --from-beginning --property print.headers=true
```

## A.7 `@RetryableTopic` varsayılanları ana topic ile eşleşmez

`numPartitions` varsayılanı `1`'dir. Ana topic üç partition'lıyken retry topic'i tek partition'lı kalırsa retry akışı darboğaz olur. Ayrıca `@RetryableTopic` DLT son eki `-dlt` iken `DeadLetterPublishingRecoverer` varsayılanı `<topic>.DLT`'dir; iki ders arasında geçiş yaparken topic isimleri sessizce ayrışabilir.

## A.8 Spring Boot 4'te `liquibase-core` tek başına Liquibase'i çalıştırmaz

Spring Boot 4'te otomatik yapılandırma modüllere bölünmüştür. `org.liquibase:liquibase-core` yalnızca kütüphanedir; changelog'u açılışta uygulayan `LiquibaseAutoConfiguration` `org.springframework.boot:spring-boot-liquibase` modülündedir.

```xml
<!-- YETMEZ: kütüphane var, otomatik yapılandırma yok -->
<dependency>
    <groupId>org.liquibase</groupId>
    <artifactId>liquibase-core</artifactId>
</dependency>

<!-- DOĞRU: modül liquibase-core'u da getirir -->
<dependency>
    <groupId>org.springframework.boot</groupId>
    <artifactId>spring-boot-liquibase</artifactId>
</dependency>
```

Eksikse Liquibase **hiç çalışmaz ve hata vermez**. Bu proje `ddl-auto: validate` kullandığı için hata açılışta yakalandı:

```text
Schema validation: missing table [customer_order]
```

`ddl-auto` `update` olsaydı Hibernate tabloları kendisi kurar, changelog hiç uygulanmaz ve sorun ancak başka bir ortamda ortaya çıkardı. Bu, sıkı ayarların sessiz hatayı nasıl gürültülü hâle getirdiğine iyi bir örnektir.

## A.9 `repository.save()` her zaman `INSERT` değildir

Anahtarı dışarıdan atanmış (`@EmbeddedId`, `@Id` ile elle verilen) bir entity'de Spring Data kaydın yeni olup olmadığını bilemez ve `merge` çağırır: mevcut satır **güncellenir**. Idempotency için birincil anahtar kısıtına güveniliyorsa bu davranış korumayı tamamen ortadan kaldırır — ikinci yazma hata vermez.

Çözüm `Persistable` uygulamaktır; ancak `isNew()` sabit `true` dönerse bu kez `delete()` ve `deleteAll()` sessizce hiçbir şey yapmaz. Doğrusu `@Transient` bir bayrak ile `@PostLoad`/`@PostPersist` geri çağrılarıdır (bkz. `ProcessedEventEntity`).

---

# Ek B — Kafka CLI komut seti

Tüm komutlar `kafka-lab` container'ı üzerinden çalışır. PowerShell satır devamı karakteri `` ` ``, bash'te `\` kullanın.

## Topic işlemleri

```powershell
# Listele
docker exec kafka-lab /opt/kafka/bin/kafka-topics.sh `
  --bootstrap-server localhost:9092 --list

# Ayrıntı: partition, leader, ISR
docker exec kafka-lab /opt/kafka/bin/kafka-topics.sh `
  --bootstrap-server localhost:9092 --describe --topic order-events

# Oluştur
docker exec kafka-lab /opt/kafka/bin/kafka-topics.sh `
  --bootstrap-server localhost:9092 `
  --create --topic order-events --partitions 3 --replication-factor 1

# Partition sayısını artır (azaltılamaz)
docker exec kafka-lab /opt/kafka/bin/kafka-topics.sh `
  --bootstrap-server localhost:9092 `
  --alter --topic order-events --partitions 6

# Sil
docker exec kafka-lab /opt/kafka/bin/kafka-topics.sh `
  --bootstrap-server localhost:9092 --delete --topic order-events
```

## Kayıt okuma ve yazma

```powershell
# Baştan oku, key ve header ile
docker exec kafka-lab /opt/kafka/bin/kafka-console-consumer.sh `
  --bootstrap-server localhost:9092 `
  --topic order-events --from-beginning `
  --property print.key=true `
  --property print.partition=true `
  --property print.offset=true `
  --property print.headers=true

# Tek partition'ı belirli offset'ten oku
docker exec kafka-lab /opt/kafka/bin/kafka-console-consumer.sh `
  --bootstrap-server localhost:9092 `
  --topic order-events --partition 0 --offset 5

# Key'li kayıt yaz (poison pill üretmek için de kullanılır)
docker exec -it kafka-lab /opt/kafka/bin/kafka-console-producer.sh `
  --bootstrap-server localhost:9092 `
  --topic order-events `
  --property parse.key=true --property key.separator=:
```

## Consumer group işlemleri

```powershell
# Tüm group'lar — retry ve dlt group'ları da burada görünür
docker exec kafka-lab /opt/kafka/bin/kafka-consumer-groups.sh `
  --bootstrap-server localhost:9092 --list

# Lag: CURRENT-OFFSET, LOG-END-OFFSET, LAG
docker exec kafka-lab /opt/kafka/bin/kafka-consumer-groups.sh `
  --bootstrap-server localhost:9092 --describe --group order-service

# Offset'i başa al (uygulama durdurulmuş olmalı)
docker exec kafka-lab /opt/kafka/bin/kafka-consumer-groups.sh `
  --bootstrap-server localhost:9092 `
  --group order-service --topic order-events `
  --reset-offsets --to-earliest --execute

# Belirli bir zamana al
docker exec kafka-lab /opt/kafka/bin/kafka-consumer-groups.sh `
  --bootstrap-server localhost:9092 `
  --group order-service --topic order-events `
  --reset-offsets --to-datetime 2026-08-23T00:00:00.000 --execute
```

`--reset-offsets` komutunu önce `--dry-run` ile çalıştırıp etkisini görmek iyi bir alışkanlıktır.

## Topic yapılandırması

```powershell
# Retention süresini kısalt
docker exec kafka-lab /opt/kafka/bin/kafka-configs.sh `
  --bootstrap-server localhost:9092 `
  --alter --entity-type topics --entity-name order-events-retry-2000 `
  --add-config retention.ms=3600000

# Mevcut ayarları göster
docker exec kafka-lab /opt/kafka/bin/kafka-configs.sh `
  --bootstrap-server localhost:9092 `
  --describe --entity-type topics --entity-name order-events
```

## Uygulama komutları

```powershell
mvn test                                                # Testler, broker gerekmez
mvn spring-boot:run                                     # Ders 8 — non-blocking retry
mvn spring-boot:run -D"spring-boot.run.profiles=blocking-retry"   # Ders 7 — blocking retry

# İkinci instance — rebalance laboratuvarı
mvn spring-boot:run -D"spring-boot.run.arguments=--server.port=8082 --spring.kafka.consumer.client-id=consumer-b"
```

## Event gönderme

```powershell
curl -X POST "http://localhost:8080/orders/order-1/events?type=CREATED"
curl -X POST "http://localhost:8080/orders/retry/events?type=CREATED"
curl -X POST "http://localhost:8080/orders/always-fail/events?type=CREATED"
curl -X POST "http://localhost:8080/orders/invalid/events?type=CREATED"
curl -X POST "http://localhost:8080/orders/ordering-demo/events?type=CREATED"
curl -X POST "http://localhost:8080/orders/ordering-demo/events?type=PAID"
```

---

# Ek C — Sözlük

| Terim | Açıklama |
|---|---|
| **Broker** | Kayıtları saklayan ve dağıtan Kafka sunucusu |
| **KRaft** | ZooKeeper'sız Kafka metadata yönetim modu |
| **Topic** | Adlandırılmış kayıt akışı |
| **Partition** | Topic'in sıralı ve bölünmez alt log'u; paralelliğin birimi |
| **Offset** | Bir partition içindeki kaydın sıra numarası |
| **Log end offset** | Partition'a yazılmış son kaydın bir sonrası |
| **Committed offset** | Group'un bir sonraki okuyacağı offset |
| **Lag** | Log end offset ile committed offset arasındaki fark |
| **Consumer group** | Partition'ları paylaşarak tüketen consumer kümesi |
| **Rebalance** | Partition sahipliğinin group içinde yeniden dağıtılması |
| **Retention** | Kaydın topic'te saklanma süresi veya boyutu |
| **Compaction** | Aynı key için yalnız son değerin saklanması |
| **Tombstone** | Compacted topic'te silme anlamına gelen `null` değerli kayıt |
| **ISR** | Leader ile senkron olan replica kümesi |
| **Idempotent producer** | Retry sırasında kaydı çoğaltmayan producer |
| **At-least-once** | Kaydın en az bir kez teslim edilmesi; duplicate mümkündür |
| **Exactly-once** | Kaydın etkisinin bir kez oluşması; kapsamı sınırlıdır |
| **DLT** | Dead Letter Topic — işlenemeyen kayıtların karantina alanı |
| **Poison pill** | Deserialize edilemeyen, listener'a hiç ulaşmayan bozuk kayıt |
| **Blocking retry** | Aynı thread ve partition üzerinde yeniden deneme |
| **Non-blocking retry** | Kaydı retry topic'ine taşıyarak yeniden deneme |
| **Head-of-line blocking** | Öndeki tek kaydın arkasındaki tüm kayıtları bekletmesi |
| **Inbox pattern** | İşlenmiş event kimliklerini saklayarak duplicate'i engelleme |
| **Outbox pattern** | Event'i business transaction ile aynı DB transaction'ında yazma |
| **Dual write** | DB ve Kafka'ya ayrı ayrı yazmaktan doğan tutarsızlık riski |
| **Schema Registry** | Event şemalarını sürümleyen ve uyumluluğu denetleyen servis |
| **CDC** | Change Data Capture — DB değişikliklerini akışa dönüştürme |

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
- [ ] AKHQ arayüzü ile topic ve lag inceleme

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
- [x] Retry scheduler'ın rolü
- [x] Retry topic ve consumer group isimlendirmesi
- [ ] Non-blocking retry laboratuvarının tüm senaryoları
- [ ] Güvenli DLT replay

## Veri tutarlılığı

- [x] Offset commit'in DB transaction garantisi vermediği
- [x] Duplicate oluşabilecek crash penceresi
- [ ] Inbox pattern
- [ ] Transactional outbox
- [ ] Kafka transactions
- [ ] Exactly-once kapsamı

## Yapılandırma ve test

- [x] Sessizce yok sayılan ayar tuzağı
- [x] Yapılandırmayı testle koruma
- [x] Profil ile alternatif laboratuvar çalıştırma
- [ ] Testcontainers ile uçtan uca test
- [ ] Hata senaryolarının otomatik testleri

## Production operasyonları

- [ ] Replication ve ISR
- [ ] Performans testi
- [ ] Monitoring ve alarm
- [ ] TLS/SASL/ACL
- [ ] Graceful deployment

---

# Önerilen çalışma yöntemi

Her ders aşağıdaki sırayla ilerlemelidir:

1. **Kavram:** Mekanizma ve garanti sınırları açıklanır.
2. **Yapılandırma:** Yalnızca gerekli ayarlar eklenir.
3. **Yapılandırma doğrulaması:** Ayarın gerçekten uygulandığı log, actuator veya testle görülür.
4. **Normal senaryo:** Başarılı akış çalıştırılır.
5. **Hata enjeksiyonu:** Crash, timeout, duplicate veya bozuk kayıt üretilir.
6. **Kafka gözlemi:** Topic, partition, offset, group ve lag kontrol edilir.
7. **Uygulama gözlemi:** Log, DB state ve metrikler incelenir.
8. **Tamamlanma testi:** Dersin ölçülebilir başarı kriteri doğrulanır.
9. **Kısa not:** Öğrenilen garanti ve trade-off tek paragrafta yazılır.

Üçüncü adım bu denetimden sonra eklendi: yanlış seviyedeki bir ayar yüzünden iki dersin laboratuvarı, hiç hata vermeden yanlış varsayımla çalışmıştı.

## Ders dokümanı şablonu

Yeni ders dokümanları mevcut yapıyı izlemelidir:

```markdown
# Ders N — Başlık

Kısa giriş: bu ders neyi çözüyor?

## Dersin hedefi
## 1..N — Konu bölümleri
## Laboratuvar
## Bu dersten kalması gerekenler
## Kontrol listesi
## Kaynaklar
```

Dosya adı kalıbı: `docs/kafka-ders-NN-kisa-baslik.md`

## Önerilen ritim

- Bir ders: 60–120 dakika
- Her 3–5 ders sonrası kontrol noktası
- Her önemli konuda en az bir başarısızlık senaryosu
- Koddan önce garanti ve failure window analizi
- “Çalıştı” yerine topic, offset, DB state ve metrikle doğrulama
- Laboratuvarın dayandığı her kritik ayar için bir test

---

# Sıradaki adım

## 1. Ders 8 laboratuvarını canlı broker üzerinde bitir

```powershell
docker compose -f docker/docker-compose.yml up -d
mvn spring-boot:run
```

Ardından sırasıyla:

1. Beş topic'in oluştuğunu `kafka-topics.sh --list` ile doğrula.
2. `retry`, `always-fail`, `invalid` ve `ordering-demo` senaryolarını çalıştır.
3. Topic, attempt ve DLT loglarını kaydet.
4. `ordering-demo` ile sıralama kaybını gözlemle.
5. Retry consumer group'larının lag'ini ayrı ayrı incele.
6. `blocking-retry` profiliyle aynı senaryoları tekrarlayıp iki stratejinin loglarını karşılaştır.

Ayrıntılı komutlar: [Ders 8 dokümanı](kafka-ders-08-non-blocking-retry-retryable-topic.md), bölüm 11.

## 2. Ders 1'e AKHQ bölümünü ekle

Compose dosyasında AKHQ zaten çalışıyor ama hiçbir derste anlatılmıyor. `http://localhost:8081` üzerinden topic, partition ve lag görünümünü Ders 1'e ekleyin.

## 3. Ders 9'a geç

**Ders 9 — Idempotent consumer ve inbox pattern.** Bu ders PostgreSQL'i Compose'a ekler ve laboratuvarın veri tutarlılığı bölümünü başlatır. Ders 8'de gözlemlenen duplicate ve sıra bozulması sorunlarının çözümü buradan başlar.

---

# Resmî kaynaklar

- [Apache Kafka Documentation](https://kafka.apache.org/documentation/)
- [Spring for Apache Kafka Reference](https://docs.spring.io/spring-kafka/reference/)
- [Spring Kafka Non-Blocking Retries](https://docs.spring.io/spring-kafka/reference/retrytopic.html)
- [Spring Boot Kafka Support](https://docs.spring.io/spring-boot/reference/messaging/kafka.html)
- [Confluent — Kafka Design Patterns](https://developer.confluent.io/patterns/)
- [AKHQ Documentation](https://akhq.io/)
