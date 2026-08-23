# Proje kuralları — kafka-lab

Bu dosya projenin bağlayıcı kurallarını içerir. Bu depoda kod yazan herkes
(insan ya da Claude) yeni kodu bu kurallara göre yazar; mevcut kod bir kuralla
çelişiyorsa dokümanı değil kodu düzeltiriz.

Mimari kurallar kod incelemesinde korunur; projede test kaynağı yoktur.

---

## 0. Kullanıcı onayı ve görev kapsamı

- Eğitim talebi yalnızca konu anlatımı ve kullanıcıyla birlikte yürütülen
  laboratuvar anlamına gelir; kendiliğinden kod, test, bağımlılık, Docker
  servisi veya doküman değişikliği yapma yetkisi vermez.
- Kullanıcı açıkça istemedikçe yeni unit test, integration test veya test
  altyapısı eklenmez; mevcut test dosyaları değiştirilmez.
- İstenen işin doğal devamı olsa bile kalıcı bir dosya değişikliği yapmadan
  önce neyin değişeceği kısaca anlatılır ve kullanıcıdan açık onay alınır.
- Kullanıcının yalnızca inceleme, açıklama veya eğitim istediği durumda proje
  salt okunur ele alınır. Komutla canlı laboratuvar çalıştırmak da önceden
  kullanıcıya sorulur.
- Doğrulama gerekiyorsa önce mevcut testler ve salt okunur kontroller
  kullanılır. Yeni doğrulama kodu ancak kullanıcı ayrıca onaylarsa yazılır.

---

## 1. Mimari: domain, application, infrastructure

Bağımlılıklar **yalnızca içeri doğru** akar:

```text
infrastructure  ──▶  application  ──▶  domain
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
│   ├── usecase                   Uygulamanın sunduğu kullanım sözleşmeleri
│   └── service                   Use case uygulamaları (ince orkestrasyon)
│   └── support                   Dış sistem soyutlamaları ve uygulama sonuçları
└── infrastructure
    ├── web                       REST controller + HTTP DTO'ları
    ├── messaging                 Kafka listener, publisher ve wire sözleşmesi
    ├── persistence               Veritabanı entity ve erişim kodu
    └── configuration             Spring/Kafka teknik yapılandırması
```

### Ne nereye yazılır

| Yazacağın şey | Yeri |
|---|---|
| İş kuralı, doğrulama, karar | `domain/model` |
| Yeni bir use case sözleşmesi | `application/usecase` |
| Dış sistem soyutlaması veya uygulama sonucu | `application/support` |
| Use case uygulaması | `application/service` |
| REST endpoint | `infrastructure/web` |
| Kafka listener, publisher ve wire DTO | `infrastructure/messaging` |
| DB entity ve erişim kodu | `infrastructure/persistence` |
| `@Bean` tanımı, Spring yapılandırması | `infrastructure/configuration` |

### Sınır kuralları

- `domain` paketinde `org.springframework`, `org.apache.kafka`, Jackson,
  `jakarta.*` import'u **yasaktır**. Lombok serbesttir (annotation'ları
  bytecode'a sızmaz).
- `application` paketinde Kafka, HTTP ve Jackson tipleri **yasaktır**.
  Spring stereotype'ları (`@Service`, `@Transactional`) serbesttir.
- Infrastructure bileşenleri iş akışını application use case'leri üzerinden
  başlatır; business kuralını kendi içinde taşımaz.
- `application/usecase` sözleşmeleri `...UseCase`, dış sistem soyutlamaları
  `...Port` ile biter ve daima `interface`'tir.
- Dış dünyanın gördüğü sözleşme (JSON/HTTP/tablo) domain modelinden **ayrı**
  bir tiptir. Çeviri infrastructure katmanında, tek bir yerde yapılır. Domain modelini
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

Bu laboratuvarın **henüz veritabanı ihtiyacı yok**; bu yüzden JPA, sürücü ve
Liquibase bağımlılıkları `pom.xml`'de bilerek yer almıyor. İhtiyaç doğduğunda
(örneğin Ders 9 — idempotent consumer / inbox pattern) kurallar şunlardır:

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
- **Katman yerleşimi:** JPA entity'leri domain modeli **değildir**.
  Entity ve veritabanı erişimi `infrastructure/persistence` altında durur;
  application katmanı yalnızca `application/support` altındaki soyutlamayı
  görür. Domain ↔ entity çevirisi infrastructure katmanında yapılır.
- Beklenen bağımlılıklar: `spring-boot-starter-data-jpa`,
  `org.postgresql:postgresql` (runtime), `org.liquibase:liquibase-core`,
  test tarafında `spring-boot-testcontainers` + `postgresql` container.

---

## 5. Kafka

- Topic ve consumer group adları sabit olarak
  `infrastructure/messaging/OrderEventTopics` içinde durur; string literal
  tekrarlanmaz.
- Kafka'ya yazılan JSON sözleşmesi
  `infrastructure/messaging/OrderEventMessage`'dır.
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

## 6. Yazım ve dil

- Kod adları (sınıf, metot, alan) İngilizce; javadoc, yorum ve loglar Türkçe.
- Javadoc "ne yapar"ı değil "neden böyle"yi anlatır. Laboratuvar sınıflarında
  hangi dersle ilgili olduğu belirtilir.
- Girinti 4 boşluk; satır uzunluğu ~80 karakter hedeflenir.

---

## 7. Komutlar

```powershell
mvn spring-boot:run                                       # Ders 8 — non-blocking retry
mvn spring-boot:run -D"spring-boot.run.profiles=blocking-retry"   # Ders 7
docker compose -f docker/docker-compose.yml up -d          # Kafka + AKHQ
```
