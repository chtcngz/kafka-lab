# Proje kuralları — kafka-lab

Bu dosya projenin bağlayıcı kurallarını içerir. Bu depoda kod yazan herkes
(insan ya da Claude) yeni kodu bu kurallara göre yazar; mevcut kod bir kuralla
çelişiyorsa dokümanı değil kodu düzeltiriz.

Kuralların bir bölümü ArchUnit ile testlere bağlanmıştır:
`src/test/java/com/example/kafkalab/architecture/HexagonalArchitectureTests.java`.
Yanlış yöne bir import eklendiğinde build kırılır.

---

## 1. Mimari: Hexagonal (ports and adapters)

Bağımlılıklar **yalnızca içeri doğru** akar:

```text
adapter  ──▶  application (port)  ──▶  domain
```

Domain hiçbir şeyi tanımaz. Application yalnızca domain'i ve kendi portlarını
tanır. Adapter'lar dışarıdaki teknolojiyi (Kafka, HTTP, veritabanı) bilir ve
portlara bağlanır. Ters yönde import **yoktur**.

### Paket haritası

```text
com.example.kafkalab
├── domain                        Saf Java. Framework yok.
│   ├── model                     Rich domain modeli ve value object'ler
│   └── exception                 İş kuralı hataları (geçici / kalıcı)
├── application
│   ├── port
│   │   ├── in                    Inbound port — use case sözleşmeleri
│   │   └── out                   Outbound port — dış dünya sözleşmeleri
│   └── service                   Use case uygulamaları (ince orkestrasyon)
├── adapter
│   ├── in
│   │   ├── web                   REST controller + HTTP DTO'ları
│   │   └── messaging             Kafka listener'ları
│   ├── out
│   │   └── messaging             Kafka publisher (outbound port uygulaması)
│   └── messaging                 Wire sözleşmesi ve topic adları (in + out ortak)
└── configuration                 Spring/Kafka teknik yapılandırması (bean wiring)
```

### Ne nereye yazılır

| Yazacağın şey | Yeri |
|---|---|
| İş kuralı, doğrulama, karar | `domain/model` |
| Yeni bir use case sözleşmesi | `application/port/in` |
| Dış dünyadan bir şey isteme sözleşmesi | `application/port/out` |
| Use case uygulaması | `application/service` |
| REST endpoint | `adapter/in/web` |
| Kafka listener | `adapter/in/messaging` |
| Kafka publisher, DB repository | `adapter/out/...` |
| `@Bean` tanımı, Spring yapılandırması | `configuration` |

### Sınır kuralları

- `domain` paketinde `org.springframework`, `org.apache.kafka`, Jackson,
  `jakarta.*` import'u **yasaktır**. Lombok serbesttir (annotation'ları
  bytecode'a sızmaz).
- `application` paketinde Kafka, HTTP ve Jackson tipleri **yasaktır**.
  Spring stereotype'ları (`@Service`, `@Transactional`) serbesttir.
- Adapter'lar birbirini çağırmaz; ortak nokta porttur.
- Port arayüzleri `...UseCase` (inbound) ve `...Port` (outbound) ile biter ve
  daima `interface`'tir.
- Dış dünyanın gördüğü sözleşme (JSON/HTTP/tablo) domain modelinden **ayrı**
  bir tiptir. Çeviri adapter'da, tek bir yerde yapılır. Domain modelini
  doğrudan serialize etmeyiz.

---

## 2. Rich domain

Model veri torbası değildir; kuralını kendisi bilir.

- **İş kuralı domain'de durur.** Application servisi kuralı kopyalamaz;
  domain'i çağırır, sonucu loglar, akışı sürer. Servis uzuyorsa kural
  muhtemelen yanlış yerdedir.
- **Anemik model yasak.** Getter/setter yığını + kuralı servise taşımak bu
  projede kabul edilmez.
- **Geçersiz nesne yaratılamaz.** Doğrulama kurucudadır; nesne var olduğu anda
  geçerlidir. Kurucu `private`, yaratım niyeti belli statik fabrikalarla
  yapılır (`OrderEvent.issue(...)`, `OrderEvent.restore(...)`).
- **Primitive obsession yerine value object.** `String orderId` yerine
  `OrderId`, `int attempt` yerine `DeliveryAttempt`. Value object'ler
  değişmezdir (`final` sınıf, `final` alan), `equals`/`hashCode` değere göredir.
- **Setter yok.** Durum değişimi niyeti anlatan metotlarla olur; mümkün
  olduğunca yeni bir nesne döndürülür (`attempt.next()`).
- Örnek: `OrderEvent.ensureProcessable(DeliveryAttempt)` — bir eventin bu
  denemede işlenip işlenemeyeceğine domain karar verir, listener değil.

---

## 3. Lombok

Lombok bu projede standarttır; elle boilerplate yazılmaz.

**Kullan:**

| Annotation | Nerede |
|---|---|
| `@RequiredArgsConstructor` | Spring bean'lerinde constructor injection |
| `@Slf4j` | Log gereken her sınıf |
| `@Getter` | Domain modeli ve value object'ler |
| `@EqualsAndHashCode`, `@ToString` | Value object'ler ve domain modeli |
| `@Builder` | Üçten fazla alanı olan nesne kurulumlarında |
| `@NoArgsConstructor(access = PRIVATE)` | Sabit taşıyan yardımcı sınıflar |

**Kullanma:**

- `@Data` — setter üretir, modeli anemik ve değişebilir yapar.
- `@Setter` — domain modelinde ve value object'te yasak.
- `@AllArgsConstructor` (public) — doğrulamayı atlatan kurucu açar; statik
  fabrika kullan.
- `@SneakyThrows` — hatayı gizler.
- Alan enjeksiyonu (`@Autowired` field) — her zaman `@RequiredArgsConstructor`
  ile `private final` alan.
- Elle `LoggerFactory.getLogger(...)` — `@Slf4j` var.

**Record ne zaman?** Yalnızca davranışsız veri taşıyıcıları için: port
command/result tipleri, HTTP DTO'ları, Kafka wire mesajları. Domain modeli
record değildir — kapsülleme ve kurucu doğrulaması gerekir.

---

## 4. Veritabanı: PostgreSQL + Liquibase

Veritabanı Ders 9 (idempotent consumer / inbox pattern) ile devreye girdi.
Kurallar şunlardır:

- **Veritabanı PostgreSQL'dir.** H2, HSQLDB ya da başka bir gömülü veritabanı
  "test kolaylığı" için bile kullanılmaz; davranış farkları gerçek hataları
  gizler.
- **Şema değişikliği yalnızca Liquibase ile yapılır.** Elle `CREATE TABLE`,
  elle `ALTER` yok.
- `spring.jpa.hibernate.ddl-auto` daima `validate` (ya da `none`).
  `update`/`create-drop` yasaktır.
- Changelog düzeni:

  ```text
  src/main/resources/db/changelog/db.changelog-master.yaml
  src/main/resources/db/changelog/changes/0001-<konu>.yaml
  src/main/resources/db/changelog/changes/0002-<konu>.yaml
  ```

  Master dosya yalnızca `include` listesidir; changeset içermez.
- Her changeset tek bir amaca hizmet eder, `id` sıra numarasıdır, `author`
  doldurulur ve mümkün olan her yerde `rollback` tanımlanır.
- **Uygulanmış bir changeset asla değiştirilmez.** Düzeltme yeni changeset ile
  yapılır (checksum çakışması yaratmamak için).
- PostgreSQL geliştirme ortamına `docker/docker-compose.yml` üzerinden eklenir;
  Kafka ile aynı Compose dosyasında durur.
- Testlerde Testcontainers + `@ServiceConnection` kullanılır; testler gerçek
  PostgreSQL'e karşı koşar.
- **Hexagonal yerleşim:** JPA entity'leri domain modeli **değildir**.
  Entity ve Spring Data repository'si `adapter/out/persistence` altında durur;
  application katmanı yalnızca `application/port/out` altındaki repository
  portunu görür. Domain ↔ entity çevirisi adapter'da yapılır.
- Bağımlılıklar: `spring-boot-starter-data-jpa`,
  `org.springframework.boot:spring-boot-liquibase`,
  `org.postgresql:postgresql` (runtime); test tarafında
  `spring-boot-testcontainers`, `org.testcontainers:testcontainers-junit-jupiter`
  ve `org.testcontainers:testcontainers-postgresql`.
- **`liquibase-core` tek başına yetmez.** Spring Boot 4'te otomatik
  yapılandırma modüllere bölünmüştür; changelog'u açılışta uygulayan
  `LiquibaseAutoConfiguration` `spring-boot-liquibase` modülündedir. Eksikse
  Liquibase sessizce hiç çalışmaz.
- Anahtarı dışarıdan atanan bir entity'de `repository.save()` `merge` çağırır
  ve mevcut satırı günceller; birincil anahtar kısıtı devreye girmez.
  Idempotency bu kısıta dayanıyorsa entity `Persistable` uygulamalıdır
  (bkz. `ProcessedEventEntity`). `isNew()` sabit `true` dönerse bu kez
  `delete()` sessizce çalışmaz — `@Transient` bayrak + `@PostLoad`/
  `@PostPersist` kullanılır.
- Farklı transaction ömrüne sahip veriler farklı tablolarda durur. Inbox
  damgası iş transaction'ı ile birlikte commit olur; teslim sayacı
  (`event_delivery`) `REQUIRES_NEW` ile bağımsız commit edilir.
- Transaction sınırı use case'te çizilir; listener'da ya da repository'de
  değil. Adapter'lar kendi transaction'larını açmaz (bağımsız commit
  gereken tek istisna teslim sayacıdır).

---

## 5. Kafka

- Topic ve consumer group adları sabit olarak
  `adapter/messaging/OrderEventTopics` içinde durur; string literal
  tekrarlanmaz.
- Kafka'ya yazılan JSON sözleşmesi `adapter/messaging/OrderEventMessage`'dır.
  Alan adları geriye dönük uyumlu kalmalıdır; sözleşme kırılıyorsa
  `schemaVersion` artar.
- `OrderEventMessage` sınıfının paket ya da adı değişirse
  `application.yaml` içindeki `spring.json.value.default.type` ve
  `spring.json.trusted.packages` ayarları da güncellenir.
- Geçici hata `TemporaryOrderServiceException`, kalıcı hata
  `InvalidOrderEventException` ile ifade edilir. Retry yapılandırması bu iki
  tipe göre karar verir; yeni bir hata tipi eklerken retry davranışını da
  belirle.
- Listener'da iş kuralı olmaz: mesajı domain modeline çevir, portu çağır.

---

## 6. Test

- Domain testleri Spring context başlatmaz; saf JUnit + AssertJ ile koşar.
- Use case testleri outbound port yerine sahte (fake) implementasyon kullanır;
  broker gerektirmez.
- Yeni bir iş kuralı eklerken önce domain testini yaz.
- `HexagonalArchitectureTests` mimari kuralların bekçisidir. Bir kural
  değişecekse önce bu testi güncelle, sonra kodu.
- Test metotları Türkçe ve niyet anlatan adlar taşır
  (`retrySiparisiUcuncuDenemedeBasariliOlur`).
- `mvn test` broker gerektirmez (`test` profili listener'ları başlatmaz) ama
  **Docker gerektirir**: Spring context'i açan testler Testcontainers ile
  gerçek PostgreSQL başlatır.
- Transaction, rollback ve veritabanı kısıtı davranışı sahte portlarla
  doğrulanamaz; bunlar gerçek PostgreSQL'e karşı koşan testlere bırakılır.

---

## 7. Yazım ve dil

- Kod adları (sınıf, metot, alan) İngilizce; javadoc, yorum, log ve test
  metot adları Türkçe.
- Javadoc "ne yapar"ı değil "neden böyle"yi anlatır. Laboratuvar sınıflarında
  hangi dersle ilgili olduğu belirtilir.
- Girinti 4 boşluk; satır uzunluğu ~80 karakter hedeflenir.

---

## 8. Komutlar

```powershell
mvn test                                                  # tüm testler (Docker gerekir)
mvn spring-boot:run                                       # Ders 8 — non-blocking retry
mvn spring-boot:run -D"spring-boot.run.profiles=blocking-retry"   # Ders 7
docker compose -f docker/docker-compose.yml up -d          # Kafka + AKHQ + PostgreSQL

# Veritabanına bağlan
docker exec -it kafka-lab-postgres psql -U kafkalab -d kafkalab
```
