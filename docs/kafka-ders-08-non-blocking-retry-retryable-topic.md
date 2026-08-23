# Ders 8 — Non-Blocking Retry ve `@RetryableTopic`

> **Not:** Bu ders yazıldığında proje düz paket yapısındaydı (`event`, `exception`, `infrastructure`). Proje o günden sonra hexagonal mimariye taşındı; ders metnindeki paket adları tarihsel olarak korunmuştur. Sınıfların güncel yerleri için [`CLAUDE.md`](../CLAUDE.md) ve README'deki **Proje yapısı** bölümüne bakın.


Ders 7'de başarısız bir kayıt, yeniden denenirken partition'ı bekletiyordu. Bu derste başarısız eventi ayrı retry topic'lerine taşıyarak ana partition'ın ilerlemeye devam etmesini sağlıyoruz. Karşılığında ödediğimiz bedeli — sıralama garantisinin kaybını — ölçülebilir biçimde gözlemleyeceğiz.

## Dersin hedefi

- Blocking ve non-blocking retry arasındaki farkı mekanizma düzeyinde açıklamak
- `@RetryableTopic` ile retry topic zinciri kurmak
- Retry topic ve consumer group isimlendirmesini doğrulamak
- Geçici ve kalıcı hataları `include` / `exclude` ile ayırmak
- `@DltHandler` ile DLT'yi gözlemlemek
- Non-blocking retry'nin ordering üzerindeki etkisini deneyle göstermek
- Hangi akışta hangi retry stratejisinin seçileceğine karar vermek

---

## 1. Head-of-line blocking problemi

Blocking retry'de consumer, başarısız kaydı yeniden denerken aynı partition'daki diğer kayıtlara geçemez.

```text
partition-0: A(hatalı), B, C, D

A başarısız  → 1s bekle → A retry → 1s bekle → A retry → DLT
B, C, D bu süre boyunca bekler
```

Retry aralığı 1 saniye ise sorun küçüktür. Ancak bağımlı bir servis 5 dakika boyunca kapalıysa ve backoff'u buna göre büyütürsek, tek bir kayıt yüzünden partition dakikalarca durur. Lag birikir, `max.poll.interval.ms` aşılırsa rebalance tetiklenir.

Non-blocking retry bu ilişkiyi tersine çevirir:

```text
partition-0: A(hatalı), B, C, D

A → order-events-retry-2000 topic'ine taşındı
B, C, D hemen işlendi

2 saniye sonra A retry topic'inde yeniden denendi
```

Ana topic'in ilerlemesi artık en yavaş kaydın hızına bağlı değildir.

---

## 2. Retry topic zinciri

Spring Kafka her gecikme katmanı için ayrı bir topic oluşturur ve her topic'in kendi consumer'ı vardır.

```text
order-events
    │ TemporaryOrderServiceException
    ▼
order-events-retry-2000   → 2 saniye bekle, yeniden dene
    │ hâlâ hatalı
    ▼
order-events-retry-4000   → 4 saniye bekle, yeniden dene
    │ hâlâ hatalı
    ▼
order-events-retry-8000   → 8 saniye bekle, yeniden dene
    │ hâlâ hatalı
    ▼
order-events-dlt
```

Bekleme, consumer thread'ini meşgul ederek değil, kaydın teslim zamanı gelene kadar partition'ın duraklatılmasıyla yapılır. Bu nedenle retry topic'lerinin gecikmeli teslimi için bir scheduler gerekir.

---

## 3. `@RetryableTopic` yapılandırması

`infrastructure/OrderEventConsumer.java`:

```java
@RetryableTopic(
        attempts = "4",
        backOff = @BackOff(
                delay = 2000,
                multiplier = 2.0,
                maxDelay = 8000
        ),
        include = TemporaryOrderServiceException.class,
        kafkaTemplate = "kafkaTemplate",
        autoCreateTopics = "true",
        numPartitions = "3",
        replicationFactor = "1"
)
@KafkaListener(
        topics = "order-events",
        groupId = "order-service"
)
public void consume(
        ConsumerRecord<String, OrderEvent> record,
        KafkaMessageHeaderAccessor accessor) {

    OrderEvent event = record.value();

    int attempt = accessor.getNonBlockingRetryDeliveryAttempt();

    log.info("... attempt={}", attempt);

    orderProcessingService.process(event, attempt);
}
```

`attempts = "4"` toplam teslim sayısıdır:

```text
1 ana topic teslimi + 3 retry topic teslimi = 4
```

Dördüncü teslim de başarısız olursa kayıt DLT'ye gider.

### Neden `numPartitions = "3"`?

`@RetryableTopic` varsayılanı `numPartitions = "1"`'dir. Ana topic üç partition'lıyken retry topic'i tek partition'lı olursa retry aşamasında paralellik bire düşer ve retry akışı ana akışın darboğazı hâline gelir. Laboratuvarda üç partition veriyoruz.

### Neden `kafkaTemplate = "kafkaTemplate"`?

Projede `KafkaTemplate<String, Object>` tipinde özel bir bean var (Ders 7, `DelegatingByTypeSerializer`). Bean'i adıyla belirtmek, generic tip eşleşmesinden kaynaklanan belirsizliği ortadan kaldırır.

---

## 4. `@RetryableTopic` varsayılanları

Annotation'ın varsayılan değerlerini bilmek, isimlendirmeyi ve davranışı tahmin etmek için gereklidir:

| Ayar | Varsayılan | Anlamı |
|---|---|---|
| `attempts` | `3` | Toplam teslim sayısı |
| `backOff` | `delay = 1000`, `multiplier = 0.0` | Sabit 1 saniye |
| `retryTopicSuffix` | `-retry` | Retry topic son eki |
| `dltTopicSuffix` | `-dlt` | DLT son eki |
| `topicSuffixingStrategy` | `SUFFIX_WITH_DELAY_VALUE` | Son eke gecikme değeri yazılır |
| `sameIntervalTopicReuseStrategy` | `SINGLE_TOPIC` | Aynı gecikmeli katmanlar tek topic'i paylaşır |
| `dltStrategy` | `ALWAYS_RETRY_ON_ERROR` | DLT işlemesi hata verirse yeniden denenir |
| `numPartitions` | `1` | Retry/DLT topic partition sayısı |
| `autoCreateTopics` | `true` | Topic'leri uygulama oluşturur |

Buradaki `dltTopicSuffix = -dlt`, Ders 7'deki `DeadLetterPublishingRecoverer` davranışından farklıdır: o varsayılan olarak `<topic>.DLT` üretir ve laboratuvarda `order-events-dlt` hedefi elle verilmişti. `@RetryableTopic` ise doğrudan `order-events-dlt` kullanır.

---

## 5. Topic ve consumer group isimleri

Uygulama ayağa kalktığında dinlenen topic'ler:

```text
order-events
order-events-retry-2000
order-events-retry-4000
order-events-retry-8000
order-events-dlt
```

Gecikme değerleri `topicSuffixingStrategy = SUFFIX_WITH_DELAY_VALUE` nedeniyle isme yazılır. Bu, `order-events-retry-0` gibi indeks tabanlı isimlere göre operasyonda çok daha okunaklıdır: topic adına bakarak kaydın ne kadar beklediğini bilirsiniz.

**Kolayca gözden kaçan nokta:** consumer group adı da aynı son ekleri alır.

```text
order-service
order-service-retry-2000
order-service-retry-4000
order-service-retry-8000
order-service-dlt
```

Bu yüzden yalnızca ana group'a bakmak yanıltıcıdır:

```powershell
# Sadece ana akışın lag'ini gösterir
docker exec kafka-lab /opt/kafka/bin/kafka-consumer-groups.sh `
  --bootstrap-server localhost:9092 --describe --group order-service

# Retry akışında bekleyen kayıtlar burada
docker exec kafka-lab /opt/kafka/bin/kafka-consumer-groups.sh `
  --bootstrap-server localhost:9092 --describe --group order-service-retry-2000
```

Tüm group'ları listelemek için:

```powershell
docker exec kafka-lab /opt/kafka/bin/kafka-consumer-groups.sh `
  --bootstrap-server localhost:9092 --list
```

Ders 25'te alarm kurarken bu ayrım önemlidir: ana topic'in lag'i sıfır olsa bile retry topic'lerinde binlerce kayıt birikmiş olabilir.

---

## 6. Fixed backoff kullanılırsa tek retry topic oluşur

`multiplier` verilmezse backoff sabittir ve `sameIntervalTopicReuseStrategy = SINGLE_TOPIC` varsayılanı devreye girer. Aynı gecikmeye sahip tüm katmanlar tek bir topic'i paylaşır:

```java
@RetryableTopic(
        attempts = "4",
        backOff = @BackOff(delay = 2000)
)
```

Sonuç:

```text
order-events
order-events-retry        ← üç deneme de bu topic'i kullanır
order-events-dlt
```

Consumer group'ları da buna göre sadeleşir: `order-service`, `order-service-retry`, `order-service-dlt`.

| Backoff | Topic sayısı | Ne zaman tercih edilir |
|---|---:|---|
| Fixed | 1 retry topic | Kısa ve öngörülebilir kesintiler; operasyonel sadelik |
| Exponential | Katman başına 1 topic | Uzun süreli kesintiler; kademeli baskı azaltma |

Exponential backoff, bağımlı servis uzun süre kapalıyken yeniden deneme baskısını azaltır. Bedeli, izlenecek ve retention'ı yönetilecek topic sayısının artmasıdır.

---

## 7. `@EnableKafkaRetryTopic` ve scheduler gerçekten zorunlu mu?

Projede şu yapılandırma var:

```java
@Configuration(proxyBeanMethods = false)
@Profile("!blocking-retry")
@EnableKafkaRetryTopic
public class KafkaRetryConfiguration {

    @Bean
    RetryTopicSchedulerWrapper retryTopicSchedulerWrapper() {

        ThreadPoolTaskScheduler scheduler = new ThreadPoolTaskScheduler();

        scheduler.setPoolSize(2);
        scheduler.setThreadNamePrefix("kafka-retry-");
        scheduler.setWaitForTasksToCompleteOnShutdown(true);
        scheduler.setAwaitTerminationSeconds(10);

        return new RetryTopicSchedulerWrapper(scheduler);
    }
}
```

Spring Kafka 4.1'de bu bean **zorunlu değildir**. Listener üzerinde `@RetryableTopic` bulunduğunda framework altyapıyı kendisi kurar ve `defaultRetryTopicSchedulerWrapper` adında bir scheduler sağlar.

Bunu bean listesinden doğrulayabilirsiniz. `@EnableKafkaRetryTopic` yokken bile şu bean'ler kayıtlıdır:

```text
org.springframework.kafka.retrytopic.internalRetryTopicConfigurationSupport
defaultRetryTopicSchedulerWrapper
org.springframework.kafka.retrytopic.internalRetryTopicConfigurer
```

`@EnableKafkaRetryTopic` ile kendi scheduler'ınızı vermenin anlamı şudur:

- Thread havuzu boyutunu ve thread adını kontrol edersiniz — retry gecikmelerinin uygulamanın başka zamanlanmış işleriyle aynı havuzu paylaşmasını engellersiniz.
- `setWaitForTasksToCompleteOnShutdown(true)` ile kapanış sırasında zamanlanmış teslimlerin yarıda kesilmesini engellersiniz.
- Thread adı `kafka-retry-` olduğu için thread dump ve loglarda retry teslimleri ayırt edilebilir hâle gelir.

Yani bu bean bir "başlatma hatası düzeltmesi" değil, bilinçli bir operasyonel tercihtir.

---

## 8. Hangi hata retry edilir?

`include` verildiğinde yalnızca listelenen exception'lar retry topic'lerine gider. Diğerleri doğrudan DLT'ye düşer.

```java
include = TemporaryOrderServiceException.class
```

| Exception | Davranış |
|---|---|
| `TemporaryOrderServiceException` | Retry topic zincirine girer |
| `InvalidOrderEventException` | Retry yapılmadan DLT |
| `DeserializationException` | Listener çağrılmadan DLT |

Alternatif olarak `exclude` kullanıp "listelenenler dışında her şeyi retry et" davranışı kurulabilir. İkisini aynı anda vermeyin.

`traversingCauses` ayarı, sarmalanmış exception zincirinin taranıp taranmayacağını belirler. Repository katmanınız gerçek hatayı `DataAccessException` içine sarıyorsa bu ayara ihtiyacınız olur.

---

## 9. Deneme sayısını okumak

Blocking retry'de deneme sayısını uygulama içinde saymak gerekiyordu. Non-blocking retry'de bilgi kaydın header'ında taşınır:

```java
int attempt = accessor.getNonBlockingRetryDeliveryAttempt();
```

Bu değer 1 tabanlıdır: ana topic teslimi `1`, ilk retry `2`, ikinci retry `3`, üçüncü retry `4`.

Header'ı ham hâliyle görmek için:

```powershell
docker exec kafka-lab /opt/kafka/bin/kafka-console-consumer.sh `
  --bootstrap-server localhost:9092 `
  --topic order-events-retry-2000 `
  --from-beginning `
  --property print.headers=true
```

`retry_topic-attempts`, `retry_topic-original-topic`, `retry_topic-original-offset` ve `retry_topic-backoff-timestamp` gibi header'lar görünür. Bu header'lar aynı zamanda DLT kayıtlarını sınıflandırmak için kullanılacak (Ders 11).

---

## 10. `@DltHandler`

```java
@DltHandler
public void processDlt(ConsumerRecord<String, OrderEvent> record) {

    OrderEvent event = record.value();

    log.error("Event DLT'ye ulaştı: topic={}, offset={}, event={}",
            record.topic(), record.offset(), event);
}
```

Parametre olarak `OrderEvent` yerine `ConsumerRecord` almak bilinçli bir tercihtir. Poison pill kayıtlarında deserialization başarısız olduğu için `record.value()` `null` olabilir; `ConsumerRecord` alındığında topic, partition ve offset bilgisi yine de loglanabilir.

### DLT tuzağı: `ALWAYS_RETRY_ON_ERROR`

`dltStrategy` varsayılanı `ALWAYS_RETRY_ON_ERROR`'dır. DLT handler'ı hata fırlatırsa kayıt yeniden teslim edilir. Handler her seferinde aynı nedenle hata veriyorsa bu bir sonsuz döngüdür ve DLT consumer'ı sürekli meşgul eder.

Bu yüzden DLT handler'ı olabildiğince basit ve hatasız olmalıdır: logla, metrik say, gerekiyorsa bir tabloya yaz. İş mantığı çalıştırmayın.

Kontrollü davranış isterseniz:

| `dltStrategy` | Davranış |
|---|---|
| `ALWAYS_RETRY_ON_ERROR` | DLT hatası yeniden denenir (varsayılan) |
| `FAIL_ON_ERROR` | DLT hatası yeniden denenmez, kayıt atlanır |
| `NO_DLT` | DLT oluşturulmaz; son denemeden sonra kayıt düşer |

---

## 11. Laboratuvar

### Hazırlık

```powershell
docker compose -f docker/docker-compose.yml up -d
mvn spring-boot:run
```

Topic'lerin oluştuğunu doğrulayın:

```powershell
docker exec kafka-lab /opt/kafka/bin/kafka-topics.sh `
  --bootstrap-server localhost:9092 --list
```

Beklenen çıktıda `order-events`, `order-events-retry-2000`, `order-events-retry-4000`, `order-events-retry-8000` ve `order-events-dlt` bulunmalıdır.

### Senaryo 1 — İlk denemede başarı

```powershell
curl -X POST "http://localhost:8080/orders/order-1/events?type=CREATED"
```

Beklenen: tek bir `attempt=1` logu, retry topic'lerine hiç uğramaz.

### Senaryo 2 — Retry sonrası başarı

```powershell
curl -X POST "http://localhost:8080/orders/retry/events?type=CREATED"
```

Beklenen log sırası:

```text
topic=order-events                attempt=1  → hata
topic=order-events-retry-2000     attempt=2  → hata
topic=order-events-retry-4000     attempt=3  → başarı
```

İki nokta dikkat çekicidir: kayıt her denemede farklı bir topic'ten gelir ve iki deneme arasındaki gecikme sırasıyla yaklaşık 2 ve 4 saniyedir.

### Senaryo 3 — Tüm denemeler başarısız

```powershell
curl -X POST "http://localhost:8080/orders/always-fail/events?type=CREATED"
```

Beklenen: `attempt=1..4` dört teslim, ardından `Event DLT'ye ulaştı` logu. Toplam süre yaklaşık `2 + 4 + 8 = 14` saniyedir.

DLT içeriğini doğrulayın:

```powershell
docker exec kafka-lab /opt/kafka/bin/kafka-console-consumer.sh `
  --bootstrap-server localhost:9092 `
  --topic order-events-dlt --from-beginning
```

### Senaryo 4 — Kalıcı hata retry edilmez

```powershell
curl -X POST "http://localhost:8080/orders/invalid/events?type=CREATED"
```

Beklenen: yalnızca `attempt=1`, ardından doğrudan DLT. Retry topic'lerinde bu eventin kaydı olmamalıdır.

### Senaryo 5 — Ordering kaybı

Bu, dersin en önemli deneyidir. Aynı `orderId` ile iki event gönderin:

```powershell
curl -X POST "http://localhost:8080/orders/ordering-demo/events?type=CREATED"
curl -X POST "http://localhost:8080/orders/ordering-demo/events?type=PAID"
```

İki event de aynı key'e sahip olduğu için aynı partition'a gider ve Kafka onları doğru sırada saklar. Ancak `CREATED` geçici olarak hata verip retry topic'ine taşınır, `PAID` ise ana topic'te hemen işlenir.

Beklenen işlenme sırası:

```text
1. CREATED  attempt=1  (hata, retry-2000'e taşındı)
2. PAID     attempt=1  (başarılı)          ← CREATED'i geçti
3. CREATED  attempt=2  (hata, retry-4000'e taşındı)
4. CREATED  attempt=3  (başarılı)
```

Sipariş "ödendi" olarak işlendikten sonra "oluşturuldu" olarak işlenmiştir. Kafka'nın partition içi sıralama garantisi bozulmamıştır; **biz** kaydı başka bir topic'e taşıyarak sıralamadan çıktık.

Bu davranış bir hata değil, non-blocking retry'nin tanımıdır. Sonucu ise nettir: durum geçişi olan akışlarda consumer'ın sırayı kendisi doğrulaması gerekir (Ders 10, state machine).

---

## 12. Ders 7 ve Ders 8'i yan yana çalıştırma

İki strateji aynı kod tabanında profillerle ayrılmıştır:

| Profil | Aktif listener | Retry mekanizması |
|---|---|---|
| (varsayılan) | `OrderEventConsumer` | `@RetryableTopic`, non-blocking |
| `blocking-retry` | `BlockingRetryOrderEventConsumer` | `DefaultErrorHandler`, blocking |

```powershell
# Ders 8 — non-blocking retry
mvn spring-boot:run

# Ders 7 — blocking retry
mvn spring-boot:run -D"spring-boot.run.profiles=blocking-retry"
```

İki listener da aynı `OrderProcessingService` iş mantığını kullanır; yalnızca hata yönetimi katmanı değişir. Aynı `always-fail` senaryosunu iki profilde çalıştırıp logları karşılaştırmak, farkı anlatmanın en hızlı yoludur:

- Blocking profilde üç deneme arka arkaya ve aynı thread'de, saniyeler içinde olur; bu sırada partition ilerlemez.
- Non-blocking profilde denemeler farklı topic'lerden, artan gecikmelerle gelir; ana partition bu sırada başka kayıtları işler.

---

## 13. Poison pill non-blocking retry ile nasıl davranır?

Bozuk JSON gönderin:

```powershell
docker exec -it kafka-lab /opt/kafka/bin/kafka-console-producer.sh `
  --bootstrap-server localhost:9092 `
  --topic order-events
```

Ardından `{bozuk-json` yazıp Enter'a basın.

`ErrorHandlingDeserializer` hatayı yakalar, listener hiç çağrılmaz. `DeserializationException` `include` listesinde olmadığı için kayıt retry topic'lerine uğramadan `order-events-dlt`'ye gider.

Burada dikkat edilmesi gereken nokta, DLT listener'ının da aynı deserializer'ı kullanmasıdır: DLT'ye düşen bozuk kayıt, DLT consumer'ında yeniden deserialize edilmeye çalışılır ve yine başarısız olur. `dltStrategy` varsayılanı `ALWAYS_RETRY_ON_ERROR` olduğu için bu döngü kendiliğinden durmaz.

Pratik yaklaşımlar:

1. `@DltHandler` imzasında `ConsumerRecord` kullanmak — `null` değere karşı dayanıklıdır.
2. DLT için ham `byte[]` okuyan ayrı bir container factory tanımlamak (Ders 11).
3. `dltStrategy = DltStrategy.FAIL_ON_ERROR` ile döngüyü kesmek, kaydı da izlenebilir biçimde kaydetmek.

Ders 11'de DLT inspector'ı yazarken bu seçeneği uygulayacağız.

---

## 14. Ne zaman hangisi?

| Durum | Öneri |
|---|---|
| Kısa süreli, saniyelik hatalar | Blocking retry |
| Sıralama iş açısından kritik | Blocking retry veya retry yok |
| Bağımlı servis dakikalarca kapalı olabilir | Non-blocking retry |
| Yüksek hacim, tek kaydın hattı durdurması kabul edilemez | Non-blocking retry |
| Kalıcı iş kuralı hatası | Retry yok, doğrudan DLT |
| Bozuk kayıt (poison pill) | Retry yok, doğrudan DLT |

İkisi birlikte de kullanılabilir: bağlantı hatası gibi anlık sorunlar için birkaç blocking retry, sonrasında uzun beklemeler için non-blocking retry. Spring Kafka bunu `RetryTopicConfigurationSupport` üzerinden `blockingRetryOn` ile destekler.

---

## 15. Bu dersten kalması gerekenler

1. Non-blocking retry, partition ilerlemesini en yavaş kayıttan bağımsız hâle getirir.
2. Bedeli sıralama garantisidir; durum geçişi olan akışlarda sırayı consumer doğrulamalıdır.
3. Topic isimleri gecikme değeriyle son eklenir; fixed backoff tek retry topic üretir.
4. Consumer group isimleri de son ek alır — lag izlemesi yalnızca ana group'a bakmamalıdır.
5. `@EnableKafkaRetryTopic` Spring Kafka 4.1'de zorunlu değil; scheduler kontrolü için tercih edilir.
6. `dltStrategy` varsayılanı `ALWAYS_RETRY_ON_ERROR`'dır; DLT handler'ı hata fırlatmamalıdır.

---

## Kontrol listesi

- [ ] Beş topic (`order-events`, üç retry, DLT) oluştu.
- [ ] `retry` eventi retry topic'inden sonra başarılı oldu.
- [ ] `always-fail` eventi dört denemeden sonra DLT'ye gitti.
- [ ] `invalid` eventi retry topic'lerine uğramadan DLT'ye gitti.
- [ ] `ordering-demo` ile `PAID`, geciken `CREATED`'i geçti.
- [ ] Fixed delay denendiğinde yalnız bir retry topic oluştuğu görüldü.
- [ ] `blocking-retry` profili ile Ders 7 davranışı yeniden üretildi.
- [ ] Retry consumer group'larının lag'i ayrı ayrı incelendi.

---

## Kaynaklar

- [Spring Kafka — Non-Blocking Retries](https://docs.spring.io/spring-kafka/reference/retrytopic.html)
- [Spring Kafka — Retry Topic yapılandırması](https://docs.spring.io/spring-kafka/reference/retrytopic/retry-config.html)
- [Spring Kafka — DLT işleme](https://docs.spring.io/spring-kafka/reference/retrytopic/dlt-strategies.html)
