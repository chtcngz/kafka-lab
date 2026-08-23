# kafka-lab

Apache Kafka + Spring Boot eğitiminin laboratuvar projesi. Her ders bu proje üzerinde çalıştırılabilir bir adım ekler; `docs/` altındaki ders dokümanları hem konuyu hem laboratuvarı anlatır.

**Eğitim planı ve ilerleme durumu:** [`docs/kafka-egitim-plani.md`](docs/kafka-egitim-plani.md)

**Proje kuralları (mimari, Lombok, rich domain, veritabanı):** [`CLAUDE.md`](CLAUDE.md)

## Teknoloji

| Bileşen | Sürüm |
|---|---|
| Apache Kafka | 4.3.x (KRaft, ZooKeeper'sız) |
| Spring Boot | 4.1 |
| Spring Kafka | 4.1 |
| Java | 21 |
| Veritabanı | PostgreSQL 18 |
| Şema yönetimi | Liquibase |
| Kalıcılık | Spring Data JPA |
| Mimari | Hexagonal (ports and adapters) |
| Boilerplate | Lombok |
| Mimari testi | ArchUnit |
| Entegrasyon testi | Testcontainers |
| Yönetim arayüzü | AKHQ |

## Hızlı başlangıç

```powershell
# 1) Kafka, AKHQ ve PostgreSQL'i başlat
docker compose -f docker/docker-compose.yml up -d

# 2) Broker'ın hazır olduğunu doğrula
docker compose -f docker/docker-compose.yml ps

# 3) Uygulamayı çalıştır
mvn spring-boot:run

# 4) Event gönder
curl -X POST "http://localhost:8080/orders/order-1/events?type=CREATED"
```

| Adres | Ne var |
|---|---|
| `http://localhost:8080` | Spring Boot uygulaması |
| `http://localhost:8081` | AKHQ — topic, partition, lag görünümü |
| `localhost:9092` | Kafka (host makineden) |
| `kafka:29092` | Kafka (Compose ağı içinden) |
| `localhost:5432` | PostgreSQL — `kafkalab / kafkalab / kafkalab` |

## Ders dokümanları

| # | Ders | Durum |
|---:|---|:---:|
| 1 | [Kafka temelleri ve Docker/CLI laboratuvarı](docs/kafka-ders-01-temeller-ve-docker.md) | ✅ |
| 2 | [Spring Boot ile String producer ve consumer](docs/kafka-ders-02-spring-boot-string-producer-consumer.md) | ✅ |
| 3 | [Producer güvenilirliği ve hata yönetimi](docs/kafka-ders-03-producer-guvenilirligi-ve-hata-yonetimi.md) | ✅ |
| 4 | [Java record ile JSON event sözleşmesi](docs/kafka-ders-04-java-record-json-event.md) | ✅ |
| 5 | [Consumer `poll()`, offset, commit ve lag](docs/kafka-ders-05-consumer-offset-commit-lag.md) | ✅ |
| 6 | [Consumer rebalancing](docs/kafka-ders-06-consumer-rebalancing.md) | ✅ |
| 7 | [Blocking retry, DLT ve poison pill](docs/kafka-ders-07-blocking-retry-dlt-poison-pill.md) | ✅ |
| 8 | [Non-blocking retry ve `@RetryableTopic`](docs/kafka-ders-08-non-blocking-retry-retryable-topic.md) | 🟨 |
| 9 | [Idempotent consumer ve inbox pattern](docs/kafka-ders-09-idempotent-consumer-inbox-pattern.md) | 🟨 |

Sıradaki ders: **Ders 10 — Veritabanı transaction sınırları.**

## Profiller

Ders 7 ve Ders 8 iki farklı retry stratejisi öğretir. İkisi aynı kod tabanında profillerle ayrılmıştır.

```powershell
# Ders 8 — non-blocking retry (varsayılan)
mvn spring-boot:run

# Ders 7 — blocking retry
mvn spring-boot:run -D"spring-boot.run.profiles=blocking-retry"
```

| Profil | Aktif listener | Retry mekanizması | Oluşan topic'ler |
|---|---|---|---|
| (varsayılan) | `OrderEventConsumer` | `@RetryableTopic` | `order-events`, `-retry-2000`, `-retry-4000`, `-retry-8000`, `-dlt` |
| `blocking-retry` | `BlockingRetryOrderEventConsumer` | `DefaultErrorHandler` | `order-events`, `-dlt` |

İki listener da aynı `ProcessOrderEventUseCase` portunu çağırır; yalnızca hata yönetimi değişir.

## Laboratuvar senaryoları

`orderId` değeri hangi hatanın üretileceğini belirler:

| `orderId` | Davranış |
|---|---|
| `order-1` (veya herhangi biri) | İlk denemede başarı |
| `retry` | İlk iki denemede geçici hata, üçüncüde başarı |
| `always-fail` | Her denemede geçici hata, sonunda DLT |
| `invalid` | Kalıcı hata, retry olmadan DLT |
| `ordering-demo` | `CREATED` gecikir, `PAID` önce işlenir — sıralama kaybı deneyi |

```powershell
curl -X POST "http://localhost:8080/orders/retry/events?type=CREATED"
curl -X POST "http://localhost:8080/orders/always-fail/events?type=CREATED"
curl -X POST "http://localhost:8080/orders/invalid/events?type=CREATED"
```

Aynı eventi ikinci kez göndermek için dönen `eventId` değerini geri verin (Ders 9 — duplicate deneyi):

```powershell
curl -X POST "http://localhost:8080/orders/order-1/events?type=CREATED&eventId=<onceki-uuid>"
```

Yan etkinin bir kez oluştuğu veritabanından doğrulanır:

```powershell
docker exec -it kafka-lab-postgres psql -U kafkalab -d kafkalab -c "SELECT * FROM customer_order;"
docker exec -it kafka-lab-postgres psql -U kafkalab -d kafkalab -c "SELECT * FROM processed_event;"
```

## Test

```powershell
mvn test
```

Testler broker gerektirmez (`test` profili listener container'larını başlatmaz) ama **Docker gerektirir**: Spring context'i açan testler Testcontainers ile gerçek bir PostgreSQL başlatır. Gömülü veritabanı (H2) bilerek kullanılmaz.

| Test | Neyi korur |
|---|---|
| `KafkaLabApplicationTests` | Context'in ayağa kalkması |
| `KafkaListenerContainerConfigurationTests` | `AckMode.RECORD` ve `concurrency=3` ayarlarının gerçekten uygulanması |
| `KafkaRetryStrategyProfileTests` | Ders 7 ve Ders 8 profillerinin doğru listener ve topic setini üretmesi |
| `HexagonalArchitectureTests` | Katman sınırları: domain'in framework tanımaması, bağımlılığın içeri akması |
| `OrderEventTest` | Laboratuvar senaryolarının domain modelindeki davranışı |
| `DeliveryAttemptTest` | Teslim denemesi sayacının kuralları |
| `OrderEventMessageTest` | Kafka JSON sözleşmesinin alan adlarıyla birlikte korunması |
| `PublishOrderEventServiceTest` | Yayınlama use case'inin broker olmadan çalışması |
| `ProcessOrderEventServiceTest` | Idempotency guard ve teslim sayacı — sahte portlarla, veritabanısız |
| `OrderEventControllerTest` | HTTP sözleşmesi: 200/503/400 yanıtları, `eventId` ile yeniden yayın |
| `CustomerOrderTest` | İş durumu sayacının domain modelindeki kuralları |
| `ConsumerNameTest` | Inbox anahtarının tüketici parçası |
| `OrderEventInboxPersistenceTest` | Gerçek PostgreSQL: rollback, birincil anahtar kısıtı, `REQUIRES_NEW` |

## Proje yapısı

Proje hexagonal (ports and adapters) mimaride yazılmıştır. Bağımlılıklar yalnızca içeri doğru akar:

```text
adapter  ──▶  application (port)  ──▶  domain
```

Domain saf Java'dır; Spring ya da Kafka tanımaz. İş kuralı domain modelinin içindedir (rich domain), listener ve controller yalnızca çeviri yapar. Kuralların tamamı [`CLAUDE.md`](CLAUDE.md) dosyasındadır ve `HexagonalArchitectureTests` tarafından derleme sonrası doğrulanır.

```text
docker/docker-compose.yml       Kafka (KRaft) + AKHQ
docs/                           Ders dokümanları ve eğitim planı
src/main/java/com/example/kafkalab
├── domain                      Framework'ten bağımsız iş modeli
│   ├── model                   OrderEvent, OrderId, DeliveryAttempt, LabScenario, CustomerOrder, ConsumerName
│   └── exception               Geçici ve kalıcı hata tipleri
├── application
│   ├── port/in                 Use case sözleşmeleri (PublishOrderEvent, ProcessOrderEvent)
│   ├── port/out                Dış dünya sözleşmeleri (OrderEventPublisherPort, ProcessedEventPort, DeliveryLogPort, CustomerOrderRepositoryPort)
│   └── service                 Use case uygulamaları
├── adapter
│   ├── in/web                  REST controller ve HTTP sözleşmesi
│   ├── in/messaging            Kafka listener'ları (Ders 7 ve Ders 8)
│   ├── out/messaging           Kafka publisher
│   ├── out/persistence         JPA entity'leri ve repository adapter'ları (Ders 9)
│   └── messaging               Wire sözleşmesi (OrderEventMessage) ve topic adları
├── configuration               Kafka producer, topic, retry, hata ve inbox yapılandırması
└── resources/db/changelog      Liquibase changelog'ları (Ders 9)
```

| Katman | Neyi bilir | Neyi bilmez |
|---|---|---|
| `domain` | İş kuralı | Spring, Kafka, JSON, HTTP |
| `application` | Domain ve portlar | Kafka, HTTP, JPA |
| `adapter` | Kafka, HTTP, JPA, portlar | Başka bir adapter'ı |
| `configuration` | Spring bean wiring | İş kuralını |

## Sık karşılaşılan sorunlar

Yapılandırmanın hata vermeden yanlış çalıştığı durumlar ve tespit yöntemleri: eğitim planındaki **Ek A — Spring Boot + Kafka yapılandırma tuzakları** bölümü.

Kafka CLI komutlarının tamamı: **Ek B — Kafka CLI komut seti**.

```powershell
# Yapılandırma değişikliği etkisiz görünüyorsa eski derleme çıktısını temizle
mvn clean test
```
