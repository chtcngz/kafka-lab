# Ders 9 — Idempotent consumer ve inbox pattern

## 1. Problem: at-least-once duplicate üretebilir

Kafka consumer bir kaydı başarıyla işledikten sonra offset commit edilmeden
çökerse aynı kayıt yeniden teslim edilir:

```text
Kafka record alındı
    ↓
DB business update COMMIT edildi
    ↓
uygulama çöktü
    ↓
Kafka offset COMMIT edilemedi
    ↓
aynı record yeniden teslim edildi
```

Bu bir Kafka hatası değildir. `AckMode.RECORD` ve at-least-once teslimin doğal
sonucudur. Producer idempotency de bunu çözmez; o yalnızca producer retry'ının
broker'a aynı kaydı istemeden iki kez yazmasını engeller.

## 2. Idempotency anahtarı

Bu projede iki kimliğin görevi farklıdır:

```text
orderId → partition seçimi ve aynı sipariş için ordering
eventId → mantıksal event kimliği ve duplicate tespiti
```

Inbox primary key'i bu nedenle `orderId` değil `eventId`'dir.

## 3. Inbox şeması

Şema elle değil Liquibase changeset'i ile oluşturulur:

```sql
CREATE TABLE processed_event (
    event_id UUID PRIMARY KEY,
    consumer_name VARCHAR(100) NOT NULL,
    processed_at TIMESTAMP WITH TIME ZONE NOT NULL
);
```

Laboratuvarın gözlemlenebilir business yan etkisi için ayrıca
`order_event_effect` tablosu vardır. Her kabul edilen event
`applied_event_count` değerini bir artırır.

## 4. Neden önce SELECT yapmıyoruz?

Şu yaklaşım yarış koşuluna açıktır:

```text
consumer A: SELECT → yok
consumer B: SELECT → yok
consumer A: INSERT
consumer B: INSERT / business update
```

Doğru karar PostgreSQL unique constraint'ine bırakılır:

```sql
INSERT INTO processed_event (...)
VALUES (...)
ON CONFLICT (event_id) DO NOTHING;
```

Etkilenen satır sayısı `0` ise event daha önce işlenmiştir.

## 5. Atomik transaction sınırı

Inbox insert ile business update aynı transaction'dadır:

```text
BEGIN
  processed_event INSERT
  order_event_effect UPSERT
COMMIT
```

İkisinden biri hata verirse ikisi de rollback olur. Inbox ayrı transaction'da
önce commit edilseydi business update başarısız olduğunda event yanlışlıkla
"işlendi" görünürdü. Business update önce ayrı commit edilseydi crash sonrası
duplicate yan etki oluşurdu.

Kafka offset'i bu PostgreSQL transaction'ının parçası değildir. DB commit
sonrası Kafka commit öncesi crash hâlâ redelivery üretir; inbox bu redelivery'yi
zararsız hâle getirir.

## 6. Hexagonal yerleşim

```text
Kafka listener
    ↓
ProcessOrderEventUseCase
    ↓
ProcessOrderEventService
    ↓
IdempotentOrderEventHandlerPort (application/support)
    ↓
IdempotentOrderEventPersistenceAdapter
    ↓
PostgreSQL
```

Application katmanı JDBC veya JPA tipi bilmez. Entity'ler domain modeli
değildir ve `infrastructure/persistence` altında tutulur.

## 7. Canlı laboratuvar sonucu

Aynı JSON ve aynı `eventId` Kafka'ya iki kez yazıldı:

```text
eventId = ed00ade6-1493-4ef0-9e0c-048d89a1c8f0
orderId = idempotency-live
```

Consumer logu:

```text
ilk teslim  → Event başarıyla işlendi
ikinci teslim → Duplicate event atlandı
```

PostgreSQL sonucu:

```text
processed_event satırı       = 1
applied_event_count          = 1
Kafka teslim sayısı          = 2
```

Bu, idempotent consumer'ın tanımıdır: işlem iki kez çağrılabilir fakat gözlenen
yan etki bir kez gerçekleşir.

## 8. PostgreSQL 18 volume notu

PostgreSQL 18+ Docker image'ında kalıcı volume `/var/lib/postgresql` noktasına
bağlanır. Eski `/var/lib/postgresql/data` bağlantısı container'ın başlamamasına
neden olur; image artık major-version'a özel alt dizin kullanır.

## 9. Bu dersten kalması gerekenler

1. At-least-once, duplicate teslim ihtimali demektir.
2. Producer idempotency consumer yan etkilerini idempotent yapmaz.
3. Duplicate anahtarı bu sözleşmede `eventId`'dir.
4. `SELECT sonra INSERT` yerine unique constraint kullanılmalıdır.
5. Inbox kaydı ile business update aynı DB transaction'ında olmalıdır.
6. DB transaction'ı Kafka offset commit'ini atomik hâle getirmez; redelivery'yi
   güvenli hâle getirir.

## Kontrol listesi

- [x] PostgreSQL Compose'a eklendi.
- [x] Şema Liquibase ile oluşturuldu.
- [x] Inbox ve business update aynı transaction'a alındı.
- [x] Aynı event iki kez yayınlandı.
- [x] İkinci teslimin yan etki üretmediği canlı doğrulandı.
- [ ] DB commit sonrası Kafka commit öncesi kontrollü crash deneyi yapıldı.
- [ ] Blocking retry'nin bellek tabanlı deneme sayacı kalıcılaştırıldı.
