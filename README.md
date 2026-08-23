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
| Mimari | Domain, application, infrastructure |
| Boilerplate | Lombok |
| Yönetim arayüzü | AKHQ |

## Hızlı başlangıç

```powershell
# 1) Kafka ve AKHQ'yu başlat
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

Sıradaki ders: **Ders 9 — Idempotent consumer ve inbox pattern.**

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

## Proje yapısı

Proje `domain`, `application` ve `infrastructure` katmanlarına ayrılmıştır. Bağımlılıklar yalnızca içeri doğru akar:

```text
infrastructure  ──▶  application  ──▶  domain
```

Domain saf Java'dır; Spring ya da Kafka tanımaz. İş kuralı domain modelinin içindedir (rich domain), listener ve controller yalnızca çeviri yapar. Kuralların tamamı [`CLAUDE.md`](CLAUDE.md) dosyasındadır.

```text
docker/docker-compose.yml       Kafka (KRaft) + AKHQ
docs/                           Ders dokümanları ve eğitim planı
src/main/java/com/example/kafkalab
├── domain                      Framework'ten bağımsız iş modeli
│   ├── model                   OrderEvent, OrderId, DeliveryAttempt, LabScenario
│   └── exception               Geçici ve kalıcı hata tipleri
├── application
│   ├── usecase                 Uygulamanın giriş sözleşmeleri ve komutları
│   ├── service                 Use case uygulamaları
│   └── support                 Uygulamanın ihtiyaç duyduğu dış dünya sözleşmeleri
└── infrastructure
    ├── web                     REST controller ve HTTP sözleşmesi
    ├── messaging               Kafka listener, publisher ve wire sözleşmeleri
    ├── persistence             PostgreSQL/Liquibase erişimi
    └── configuration           Spring bean, Kafka, retry ve topic yapılandırması
```

| Katman | Neyi bilir | Neyi bilmez |
|---|---|---|
| `domain` | İş kuralı | Spring, Kafka, JSON, HTTP |
| `application` | Domain, use case ve support sözleşmeleri | Kafka, HTTP, veritabanı ayrıntıları |
| `infrastructure` | Application sözleşmeleri, Kafka, HTTP, veritabanı ve Spring | Domain iş kuralı üretmeyi |

## Sık karşılaşılan sorunlar

Yapılandırmanın hata vermeden yanlış çalıştığı durumlar ve tespit yöntemleri: eğitim planındaki **Ek A — Spring Boot + Kafka yapılandırma tuzakları** bölümü.

Kafka CLI komutlarının tamamı: **Ek B — Kafka CLI komut seti**.

```powershell
# Yapılandırma değişikliği etkisiz görünüyorsa eski derleme çıktısını temizle
mvn clean test
```
