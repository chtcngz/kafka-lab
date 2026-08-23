# Ders 9 — Idempotent Consumer ve Inbox Pattern

Ders 7 ve Ders 8'de başarısız bir eventi nasıl yeniden deneyeceğimizi öğrendik. Retry'nin doğal sonucu şudur: **aynı event birden fazla kez işlenir**. Bu derste yan etkinin tekrarlanmasını engelliyoruz — logla değil, veritabanı kısıtıyla.

Bu ders laboratuvara ilk kez bir veritabanı ekler: PostgreSQL, Liquibase ve JPA.

## Dersin hedefi

- Kafka'nın "en az bir kez" teslim garantisinin neyi zorunlu kıldığını görmek
- Offset commit ile veritabanı transaction'ının neden atomik olmadığını açıklamak
- Inbox tablosu ve birincil anahtar kısıtıyla idempotent consumer yazmak
- İş güncellemesi ile idempotency damgasını aynı transaction'a almak
- Şemayı Liquibase ile yönetmek, Hibernate'e ürettirmemek
- JPA entity'sini domain modelinden ayrı tutmak (hexagonal)
- Blocking retry'nin bellekteki teslim sayacını kalıcı depoya taşımak

---

## 1. Kafka en az bir kez teslim eder

Consumer, işi bitirdikten sonra offset commit eder. İki adım arasındaki her kesinti aynı kaydın yeniden teslim edilmesine yol açar.

Duplicate'in kaynakları:

| Kaynak | Ne olur |
|---|---|
| Offset commit öncesi çökme | Kayıt işlendi, offset yazılmadı; yeniden teslim edilir |
| Rebalance | Partition başka bir consumer'a geçer, commit edilmemiş kayıtlar tekrar okunur |
| `max.poll.interval.ms` aşımı | Consumer gruptan atılır, işlediği kayıtlar tekrar dağıtılır |
| Retry ve DLT replay | Ders 7/8'in retry topic'leri ve Ders 11'in replay operasyonu aynı eventi tekrar getirir |
| Producer retry | `enable.idempotence=false` olsaydı producer aynı kaydı iki kez yazabilirdi |

Bunların hiçbiri hata değildir; sistemin normal çalışmasıdır. "Exactly once" bir teslim garantisi değil, **etkinin bir kez oluşması**dır. Etkiyi bir kez oluşturmak consumer'ın işidir.

---

## 2. Dual write: offset commit ile transaction atomik değildir

Consumer iki farklı sisteme yazar: veritabanına iş sonucunu, Kafka'ya offset'i. İkisini tek bir atomik işleme sokmanın yolu yoktur.

```text
1) DB transaction commit
2) Kafka offset commit
        ▲
        └── arada çökme: iş yapıldı, offset yazılmadı
            → event yeniden teslim edilir → yan etki İKİ KEZ
```

Sırayı ters çevirmek sorunu çözmez, yön değiştirir:

```text
1) Kafka offset commit
2) DB transaction commit
        ▲
        └── arada çökme: offset ilerledi, iş yapılmadı
            → event bir daha gelmez → iş KAYBOLUR
```

Kaybolan iş, tekrarlanan işten daha kötüdür. Bu yüzden "önce iş, sonra offset" sırası seçilir ve duplicate ihtimali **kabul edilip yönetilir**. Yönetmenin adı inbox pattern'dir.

---

## 3. Idempotency anahtarı hangisidir?

Laboratuvarın event sözleşmesinde iki kimlik var ve sorumlulukları farklı:

```text
Kafka key = orderId → partition seçimi, aynı sipariş için sıralama
eventId   = UUID    → eventin tekil kimliği, duplicate tespiti
```

`orderId` idempotency anahtarı **olamaz**: aynı sipariş için `CREATED`, `PAID`, `SHIPPED` gelir; hepsi işlenmelidir. Anahtar `eventId`'dir ve producer tarafından bir kez üretilir. Aynı eventin yeniden teslimi aynı `eventId` ile gelir — bu yüzden `OrderEventMessage` sözleşmesinde `eventId` alanı vardır.

Anahtarın ikinci parçası tüketicidir:

```text
(event_id, consumer_name)
```

Aynı eventi iki farklı mantıksal tüketici (sipariş işleme ve raporlama) işleyebilir; her biri kendi damgasını basar. Damga "bu event işlendi" değil, "bu event **bu tüketici** tarafından işlendi" demektir.

---

## 4. Inbox pattern

Akış üç adımdır ve **ilk ikisi tek bir transaction içindedir**:

```text
┌─ transaction başlar ────────────────────────────────┐
│  1. processed_event'te damga var mı?  → varsa çık   │
│  2. iş güncellemesi (customer_order)                │
│  3. damgayı yaz (processed_event)                   │
└─ commit ────────────────────────────────────────────┘
                    ▼
            Kafka offset commit
```

Damga ile iş aynı transaction'da olmak zorundadır. Ayrı commit edilselerdi:

- Önce iş, sonra damga → arada çökme: damga yok, iş tekrar yapılır.
- Önce damga, sonra iş → arada çökme: damga var, iş hiç yapılmaz ve bir daha da yapılmaz.

Tek transaction bu pencereyi kapatır. Geriye yalnızca "iş yapıldı + damga yazıldı, offset yazılmadı" hâli kalır — bu durumda event tekrar gelir, damga görülür, hiçbir şey yapılmaz. İstenen davranış budur.

---

## 5. Şema ve Liquibase

Şemayı **Liquibase** üretir, Hibernate değil.

```text
src/main/resources/db/changelog/
├── db.changelog-master.yaml          yalnızca include listesi
└── changes/
    ├── 0001-processed-event.yaml     inbox tablosu
    ├── 0002-event-delivery.yaml      kalıcı teslim sayacı
    └── 0003-customer-order.yaml      ölçülebilir iş durumu
```

Inbox tablosu:

```sql
CREATE TABLE processed_event (
    event_id      UUID                     NOT NULL,
    consumer_name VARCHAR(100)             NOT NULL,
    processed_at  TIMESTAMP WITH TIME ZONE NOT NULL,
    CONSTRAINT pk_processed_event PRIMARY KEY (event_id, consumer_name)
);
```

Kurallar:

- Master dosya changeset içermez; yalnızca `include` listesidir.
- Her changeset tek bir amaca hizmet eder, `author` doldurulur, mümkün olan her yerde `rollback` tanımlanır.
- **Uygulanmış bir changeset asla değiştirilmez.** Liquibase her changeset'in checksum'ını `databasechangelog` tablosunda tutar; dosyayı sonradan düzenlemek açılışta checksum hatası verir. Düzeltme yeni changeset ile yapılır.

Hibernate tarafında:

```yaml
spring:
  jpa:
    hibernate:
      ddl-auto: validate
```

`validate`, entity ile tablo ayrıştığı anda uygulamayı **açılışta** durdurur. `update` olsaydı Hibernate şemayı sessizce değiştirir, changelog gerçeği anlatmayı bırakır ve iki ortam birbirinden ayrışırdı.

### Neden PostgreSQL, neden H2 değil?

"Test kolaylığı" için gömülü veritabanı kullanmıyoruz. H2'nin kısıt hataları, tip davranışı ve `TIMESTAMP WITH TIME ZONE` semantiği PostgreSQL'den farklıdır; bu dersin tamamı bir **kısıt ihlalinin doğru anda fırlaması** üzerine kuruludur. Testler Testcontainers ile gerçek PostgreSQL'e karşı koşar.

---

## 6. Hexagonal yerleşim: entity domain modeli değildir

```text
application/port/out
├── ProcessedEventPort              inbox sözleşmesi
├── DeliveryLogPort                 teslim sayacı sözleşmesi
└── CustomerOrderRepositoryPort     iş durumu sözleşmesi

adapter/out/persistence
├── EventConsumerKey                (event_id, consumer_name) bileşik anahtarı
├── ProcessedEventEntity            + ProcessedEventJpaRepository
├── EventDeliveryEntity             + EventDeliveryJpaRepository
├── CustomerOrderEntity             + CustomerOrderJpaRepository
├── ProcessedEventPersistenceAdapter
├── DeliveryLogPersistenceAdapter
└── CustomerOrderPersistenceAdapter

domain/model
├── CustomerOrder                   iş durumu; sayacı kendisi artırır
└── ConsumerName                    inbox anahtarının ikinci parçası
```

`CustomerOrderEntity` ile `CustomerOrder` bilerek ayrı tiplerdir. Entity tablonun biçimini taşır (`@Column`, `@Id`, sütun uzunlukları); domain modeli kuralı taşır:

```java
public CustomerOrder apply(OrderEvent event) {

    if (!orderId.equals(event.getOrderId())) {
        throw new InvalidOrderEventException(
                "Event başka bir siparişe ait. beklenen="
                        + orderId + ", gelen=" + event.getOrderId()
        );
    }

    return new CustomerOrder(
            orderId,
            handledEventCount + 1,
            event.getEventType(),
            event.getOccurredAt()
    );
}
```

Sayaç artırma kuralı serviste değil, modeldedir. Model değişmezdir; `apply` yeni bir nesne döndürür.

Bu ayrım `HexagonalArchitectureTests` ile korunur:

```java
@ArchTest
static final ArchRule jpaEntityleriYalnizcaPersistenceAdapterindaDurur =
        classes()
                .that().areAnnotatedWith(Entity.class)
                .should().resideInAPackage(PERSISTENCE_ADAPTER);
```

Uygulama katmanının yasaklı paket listesine `jakarta.persistence..` ve `org.springframework.data..` eklendi. `org.springframework.transaction` bilerek listede değildir: transaction sınırını use case çizer.

---

## 7. Use case: sınırın çizildiği yer

`application/service/ProcessOrderEventService.java`:

```java
@Override
@Transactional
public void process(OrderEvent event, DeliveryAttempt attempt) {

    if (processedEvents.isProcessed(event.getEventId(), consumerName)) {
        log.info("Duplicate event atlandı. eventId={}", event.getEventId());
        return;
    }

    event.ensureProcessable(attempt);

    CustomerOrder order = customerOrders.findById(event.getOrderId())
            .map(existing -> existing.apply(event))
            .orElseGet(() -> CustomerOrder.startWith(event));

    customerOrders.save(order);

    processedEvents.markProcessed(
            event.getEventId(), consumerName, Instant.now());
}
```

Dikkat edilecek noktalar:

- `@Transactional` **use case'tedir**, listener'da ya da repository'de değil. Bir "iş" burada başlar, burada biter.
- Damga kontrolü ilk adımdır: duplicate ise senaryo bile çalıştırılmaz.
- `ensureProcessable` hata fırlatırsa transaction geri alınır; ne iş ne damga kalır.
- Adapter'lar kendi transaction'larını açmaz (teslim sayacı hariç, bkz. bölüm 8).

`consumerName` domain tipidir ve `configuration` katmanında bağlanır:

```java
@Bean
ConsumerName inboxConsumerName() {
    return ConsumerName.of(OrderEventTopics.CONSUMER_GROUP);
}
```

Uygulama katmanı bir `ConsumerName` görür; Kafka'nın consumer group kavramını görmez.

---

## 8. Neden iki tablo? Teslim sayacının ayrı transaction'ı

Ders 7'nin blocking retry listener'ı deneme sayısını bellekte tutuyordu:

```java
// Ders 7 — artık yok
private final ConcurrentHashMap<UUID, DeliveryAttempt> attempts =
        new ConcurrentHashMap<>();
```

Bu sayaç uygulama yeniden başladığında ya da partition başka bir consumer'a geçtiğinde sıfırlanıyordu. Artık `event_delivery` tablosunda duruyor ve listener yalnızca eventi teslim ediyor:

```java
processOrderEvent.process(event);   // deneme sayısını uygulama çözer
```

Sayaç neden inbox tablosuna eklenmedi? Çünkü **transaction sınırları farklı**:

| | `processed_event` | `event_delivery` |
|---|---|---|
| Ne zaman yazılır | İş başarıyla bitince | Her teslimatta |
| Transaction | İş transaction'ı ile aynı | Kendi transaction'ı |
| Rollback olursa | Yazılmamalı | Yazılmış kalmalı |

```java
@Override
@Transactional(propagation = Propagation.REQUIRES_NEW)
public DeliveryAttempt recordDelivery(
        UUID eventId, ConsumerName consumer, Instant seenAt) { ... }
```

`REQUIRES_NEW` olmasaydı: `retry` senaryosunda ilk teslimat hata verir, transaction geri alınır, sayaç da geri alınır. Sonraki teslimat yine "1. deneme" olur ve "üçüncü denemede başarılı ol" kuralı **hiçbir zaman** üçüncü denemeye ulaşmaz. Sonsuz retry.

Bunu doğrulayan test:

```java
@Test
void teslimSayaciIsTransactionGeriAlinsaDaArtar() {

    OrderEvent event = event("always-fail");

    for (int i = 0; i < 2; i++) {
        assertThatThrownBy(() -> processOrderEvent.process(event))
                .isInstanceOf(TemporaryOrderServiceException.class);
    }

    assertThat(deliveryLog.findAttempt(event.getEventId(), consumerName))
            .contains(DeliveryAttempt.of(2));

    assertThat(handledEventCount("always-fail")).isZero();
}
```

---

## 9. İki sessiz tuzak

### `save()` her zaman `INSERT` değildir

Anahtarı dışarıdan atanmış bir entity'de Spring Data, kaydın yeni olup olmadığını anlayamaz ve `merge` çağırır. `merge` mevcut satırı **günceller**. O durumda ikinci damga yazma girişimi hata vermez, `processed_at` sessizce güncellenir ve birincil anahtar kısıtı bizi korumaz.

Çözüm, entity'nin kendi durumunu bildirmesidir:

```java
@Entity
public class ProcessedEventEntity implements Persistable<EventConsumerKey> {

    @Transient
    private boolean persisted;

    @Override
    public boolean isNew() {
        return !persisted;
    }

    @PostLoad
    @PostPersist
    void markPersisted() {
        this.persisted = true;
    }
}
```

`isNew()` her zaman `true` dönseydi ikinci bir tuzak açılırdı: Spring Data "yeni" saydığı bir kaydı silmeye çalışmaz, `deleteAll()` sessizce hiçbir şey yapmaz. Bayrak iki davranışı da doğru tutar.

Kısıtın gerçekten çalıştığını doğrulayan test:

```java
@Test
void ayniDamgaIkinciKezYazilamaz() {

    UUID eventId = UUID.randomUUID();

    processedEvents.markProcessed(eventId, consumerName, Instant.now());

    assertThatThrownBy(() ->
            processedEvents.markProcessed(
                    eventId, consumerName, Instant.now()))
            .isInstanceOf(DataIntegrityViolationException.class);
}
```

### "Önce sor, sonra yaz" yarışa açıktır

İki teslimat aynı anda çalışırsa ikisi de sorguda damgayı göremeyip işi yapabilir. Yarışı çözen şey uygulama kodu değil, **tablonun birincil anahtarıdır**: ikinci `INSERT` hata alır, transaction geri alınır ve event yeniden teslim edildiğinde sorgu damgayı görür. Doğruluk uygulamada değil, veritabanı kısıtındadır. Kod yalnızca "mutlu yolu" hızlandırır.

---

## 10. Spring Boot 4 tuzağı: `liquibase-core` tek başına yetmez

Spring Boot 4'te otomatik yapılandırma modüllere bölünmüştür. `org.liquibase:liquibase-core` yalnızca kütüphaneyi getirir; changelog'u açılışta çalıştıran `LiquibaseAutoConfiguration` ayrı bir modüldedir:

```xml
<dependency>
    <groupId>org.springframework.boot</groupId>
    <artifactId>spring-boot-liquibase</artifactId>
</dependency>
```

Yalnız `liquibase-core` eklenirse Liquibase **sessizce hiç çalışmaz**. Hata ancak Hibernate doğrulamasında görünür:

```text
Schema validation: missing table [customer_order]
```

`ddl-auto: validate` olmasaydı bu hata da görünmeyecek, uygulama boş bir şemayla açılıp ilk sorguda patlayacaktı. Sessiz yapılandırma hatalarını yakalayan şey, sıkı ayarlardır.

---

## 11. Duplicate nasıl üretilir?

REST uç noktası artık isteğe bağlı bir `eventId` alır. Verilirse event yeni kimlik almaz, **aynı kimlikle** tekrar yayınlanır:

```java
PublishOrderEventCommand command = eventId == null
        ? PublishOrderEventCommand.issue(identifier, type)
        : PublishOrderEventCommand.replay(identifier, type, eventId);
```

Bu, üretim kodu değil laboratuvar aletidir; producer'ın aynı eventi ikinci kez göndermesini taklit eder.

---

## 12. Laboratuvar

### Hazırlık

```powershell
docker compose -f docker/docker-compose.yml up -d
docker compose -f docker/docker-compose.yml ps
mvn spring-boot:run
```

Açılışta Liquibase üç changeset'i uygular. Doğrulama:

```powershell
docker exec -it kafka-lab-postgres psql -U kafkalab -d kafkalab -c "\dt"
docker exec -it kafka-lab-postgres psql -U kafkalab -d kafkalab -c "SELECT id, filename FROM databasechangelog;"
```

Laboratuvar boyunca kullanılacak sorgular:

```sql
SELECT * FROM customer_order;
SELECT * FROM processed_event;
SELECT event_id, attempt_count, first_seen_at, last_seen_at FROM event_delivery;
```

### Senaryo 1 — Aynı event iki kez

```powershell
# 1) Yeni event gönder, dönen eventId'yi not al
curl -X POST "http://localhost:8080/orders/order-1/events?type=CREATED"

# 2) AYNI eventId ile tekrar gönder
curl -X POST "http://localhost:8080/orders/order-1/events?type=CREATED&eventId=<1.adimdaki-uuid>"
```

Beklenen log:

```text
Event başarıyla işlendi. eventId=..., orderId=order-1, attempt=1, handledEventCount=1
Duplicate event atlandı. eventId=..., orderId=order-1, attempt=1, consumer=order-service
```

Beklenen durum: `customer_order.handled_event_count = 1`, `processed_event` tek satır.

### Senaryo 2 — Farklı eventler sayacı artırır

```powershell
curl -X POST "http://localhost:8080/orders/order-1/events?type=PAID"
curl -X POST "http://localhost:8080/orders/order-1/events?type=SHIPPED"
```

`handled_event_count` 3'e çıkar, `last_event_type` `SHIPPED` olur. Idempotency "her şeyi bir kez işle" değil, "aynı eventi bir kez işle" demektir.

### Senaryo 3 — Yeniden teslim (crash simülasyonu)

Gerçek çökmeyi yakalamak yerine offset'i geri alarak aynı pencereyi deterministik olarak üretiyoruz:

```powershell
# Uygulamayı durdur (Ctrl+C)

docker exec -it kafka-lab /opt/kafka/bin/kafka-consumer-groups.sh `
  --bootstrap-server localhost:9092 `
  --group order-service `
  --topic order-events `
  --reset-offsets --to-earliest --execute

# Uygulamayı tekrar başlat
mvn spring-boot:run
```

Tüm eventler yeniden teslim edilir. Loglar "Duplicate event atlandı" ile dolar, `customer_order` **değişmez**. Inbox olmasaydı her sayaç ikiye katlanırdı.

### Senaryo 4 — Başarısız işlemde iş ve damga birlikte geri alınır

```powershell
curl -X POST "http://localhost:8080/orders/always-fail/events?type=CREATED"
```

Dört teslimat da başarısız olur, event DLT'ye gider. Beklenen durum:

```sql
SELECT * FROM customer_order WHERE order_id = 'always-fail';   -- boş
SELECT * FROM processed_event;                                  -- bu event yok
SELECT attempt_count FROM event_delivery;                       -- yalnızca blocking-retry profilinde artar
```

Yarım kalmış iş yoktur: transaction her denemede geri alındı.

### Senaryo 5 — Kalıcı teslim sayacı (blocking retry)

```powershell
mvn spring-boot:run -D"spring-boot.run.profiles=blocking-retry"

curl -X POST "http://localhost:8080/orders/retry/events?type=CREATED"
```

`retry` senaryosu ilk iki denemede geçici hata verir, üçüncüde başarılı olur. `event_delivery` tablosunda `attempt_count = 3` görünür.

Şimdi kalıcılığın farkını gösterin: uygulamayı üçüncü denemeden **önce** durdurun (`Ctrl+C`), sonra yeniden başlatın. Ders 7'de sayaç sıfırlanır ve olay yeniden birinci denemeden başlardı; artık sayaç `event_delivery` tablosundan devam eder.

### Senaryo 6 — Non-blocking retry ile duplicate

Varsayılan profilde `retry` eventi retry topic'lerinden geçerek başarılı olur. Başarıdan sonra aynı `eventId` ile tekrar gönderin:

```powershell
curl -X POST "http://localhost:8080/orders/retry/events?type=CREATED&eventId=<basarili-eventId>"
```

Event retry topic'lerine hiç uğramaz: ilk teslimatta damga görülür ve atlanır. Inbox, retry mekanizmasından bağımsız çalışır.

---

## 13. Testler

```powershell
mvn test
```

`mvn test` broker gerektirmez ama **Docker gerektirir**: Spring context'i açan testler Testcontainers ile gerçek bir PostgreSQL başlatır.

| Test | Neyi korur |
|---|---|
| `CustomerOrderTest` | Sayaç kuralının domain modelinde olması, modelin değişmezliği |
| `ConsumerNameTest` | Inbox anahtarının ikinci parçasının doğrulanması |
| `ProcessOrderEventServiceTest` | Duplicate atlama ve sayaç çözümü — sahte portlarla, veritabanısız |
| `OrderEventInboxPersistenceTest` | Gerçek PostgreSQL: rollback, birincil anahtar kısıtı, `REQUIRES_NEW` |
| `KafkaLabApplicationTests` | Liquibase'in çalışması ve `ddl-auto=validate` doğrulaması |
| `HexagonalArchitectureTests` | Entity'nin adapter'da kalması, uygulamanın JPA görmemesi |

Sahte portlarla yazılan test transaction davranışını doğrulayamaz — sahte deponun rollback'i yoktur. Bu yüzden rollback, kısıt ve propagation davranışı gerçek veritabanına karşı koşan teste bırakılmıştır.

---

## 14. Idempotency her zaman inbox gerektirir mi?

Hayır. Inbox, **doğal olarak idempotent olmayan** işler içindir (sayaç artırma, para tahsilatı, e-posta gönderme). Bazı işlemler tekrarlansa da sonucu değiştirmez:

| İşlem | Inbox gerekir mi |
|---|---|
| `UPDATE ... SET status = 'PAID' WHERE id = ?` | Hayır — aynı değeri yazmak sonucu değiştirmez |
| Upsert (`INSERT ... ON CONFLICT DO NOTHING`) | Hayır — kısıt yeterli |
| `handled_event_count = handled_event_count + 1` | **Evet** |
| Dış servise ödeme çağrısı | Evet (ya da dış servisin idempotency key'i) |

Kural: yan etki **birikimli** ya da **dışarıya görünür** ise idempotency anahtarına ihtiyaç vardır.

---

## 15. Bu dersten kalması gerekenler

- Kafka en az bir kez teslim eder; "exactly once" bir teslim garantisi değil, etkinin bir kez oluşmasıdır.
- Offset commit ile DB transaction atomik değildir. Doğru sıra "önce iş, sonra offset"tir; kalan risk duplicate'tir ve yönetilir.
- Idempotency anahtarı `eventId`'dir, `orderId` değil. Anahtar tüketici adıyla birlikte anlam kazanır.
- İş güncellemesi ile inbox damgası **aynı transaction**'da olmalıdır.
- Doğruluğu sağlayan şey uygulama kodu değil, veritabanı kısıtıdır.
- Farklı transaction ömrüne sahip veriler farklı tablolarda durur (`processed_event` ve `event_delivery`).
- Şemayı Liquibase yönetir; `ddl-auto` daima `validate`.
- Sessiz yapılandırma hataları (eksik `spring-boot-liquibase`, `merge` yapan `save()`) ancak sıkı ayarlar ve gerçek veritabanına karşı koşan testlerle yakalanır.

---

## Kontrol listesi

- [ ] `docker compose up -d` sonrası `postgres` servisi sağlıklı
- [ ] Uygulama açılışında üç changeset uygulanıyor, `databasechangelog` üç satır
- [ ] Aynı `eventId` ikinci kez gönderildiğinde `handled_event_count` artmıyor
- [ ] Offset reset sonrası tüm eventler yeniden teslim ediliyor ama iş durumu değişmiyor
- [ ] `always-fail` eventinden sonra `customer_order` ve `processed_event` boş
- [ ] `blocking-retry` profilinde `event_delivery.attempt_count` uygulama yeniden başlasa da devam ediyor
- [ ] `mvn test` yeşil (Docker açık)
- [ ] `ddl-auto` `validate`; elle `CREATE TABLE` yok

---

## Kaynaklar

- [Spring Framework — Transaction propagation](https://docs.spring.io/spring-framework/reference/data-access/transaction/declarative/tx-propagation.html)
- [Spring Data JPA — Entities with manually assigned identifiers](https://docs.spring.io/spring-data/jpa/reference/jpa/entity-persistence.html)
- [Spring Boot — Testcontainers ile entegrasyon testi](https://docs.spring.io/spring-boot/reference/testing/testcontainers.html)
- [Liquibase — YAML changelog biçimi](https://docs.liquibase.com/concepts/changelogs/yaml-format.html)
- [Microservices.io — Idempotent consumer pattern](https://microservices.io/patterns/communication-style/idempotent-consumer.html)
- [Confluent — Message delivery guarantees](https://docs.confluent.io/kafka/design/delivery-semantics.html)
