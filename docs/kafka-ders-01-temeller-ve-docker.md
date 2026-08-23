# Ders 1 — Kafka Temelleri ve Docker Laboratuvarı

**Durum:** ✅ Tamamlandı  
**Proje:** `kafka-lab`  
**Kafka:** Apache Kafka 4.3.1, KRaft modu

## Dersin hedefi

Bu dersin sonunda:

- Kafka'nın hangi problemi çözdüğünü,
- broker, topic, partition, record ve offset ilişkisini,
- key'in partition ve ordering üzerindeki etkisini,
- consumer group'un paralelliği nasıl belirlediğini,
- Kafka'yı Docker Compose ile nasıl çalıştıracağımızı,
- CLI üzerinden topic oluşturup mesaj gönderip okumayı

anlamış ve uygulamış olacağız.

---

## 1. Kafka nedir?

Kafka, servislerin birbirine doğrudan ve senkron biçimde bağlanmak zorunda kalmadan veri alışverişi yapmasını sağlayan dağıtık bir event streaming platformudur.

Doğrudan HTTP bağımlılığı:

```text
Order Service
    ↓ HTTP
Payment Service
    ↓ HTTP
Notification Service
```

Servislerden biri yavaş veya kapalı olduğunda zincirin tamamı etkilenebilir.

Kafka ile:

```text
Order Service
    ↓ event
Kafka topic
    ├── Payment Service
    ├── Notification Service
    └── Analytics Service
```

Producer eventi Kafka'ya yazar. Consumer servisler eventi kendi hızlarında ve birbirlerinden bağımsız olarak okur.

---

## 2. Temel kavramlar

### Broker

Kafka cluster içindeki çalışan Kafka sunucusudur.

```text
Kafka cluster
├── broker-1
├── broker-2
└── broker-3
```

Yerel laboratuvarda tek broker kullanıyoruz. Production ortamında dayanıklılık için genellikle birden fazla broker bulunur.

### KRaft controller

Kafka 4.x, cluster metadata'sını yönetmek için ZooKeeper yerine KRaft kullanır.

Controller şu tür metadata'yı yönetir:

- Broker üyeliği
- Topic ve partition bilgileri
- Partition leader seçimi
- Cluster metadata değişiklikleri

Laboratuvarımızdaki tek node hem broker hem controller rolünü üstlenir:

```yaml
KAFKA_PROCESS_ROLES: broker,controller
```

### Topic

Eventlerin mantıksal olarak yazıldığı akıştır.

Örnek topic:

```text
orders
```

Topic bir veritabanı tablosu değildir. Partition'lara bölünmüş, sıralı ve append-only kayıt log'udur.

### Partition

Topic'in fiziksel paralellik birimidir.

```text
orders
├── partition-0
├── partition-1
└── partition-2
```

Her partition kendi içinde sıralıdır:

```text
partition-0:
offset 0 → CREATED
offset 1 → PAID
offset 2 → SHIPPED
```

Kafka topic'in tamamında global ordering sağlamaz. Ordering yalnızca bir partition içinde sağlanır.

### Record

Kafka kaydı temel olarak şunlardan oluşur:

```text
key
value
headers
timestamp
topic
partition
offset
```

İlk örneğimiz:

```text
key   = order-1
value = CREATED
```

### Offset

Partition içindeki kaydın sıralı konumudur.

```text
partition-1
offset 0 → order-1 CREATED
offset 1 → order-1 PAID
offset 2 → order-1 SHIPPED
```

Offset yalnızca bulunduğu partition içinde anlamlıdır. `partition-0/offset-5` ile `partition-1/offset-5` farklı kayıtlardır.

### Producer

Kafka'ya record gönderen uygulamadır.

```text
Order API → Kafka
```

Producer:

- Topic'i seçer.
- Key ve value üretir.
- Key üzerinden partition seçimine katılır.
- Broker acknowledgment sonucunu alır.

### Consumer

Kafka topic'lerinden record okuyup işleyen uygulamadır.

```text
Kafka → Order Consumer
```

### Consumer group

Aynı işi paylaşan consumer'ların oluşturduğu gruptur.

```text
group.id = order-service
```

Üç partition ve tek consumer:

```text
consumer-a → P0, P1, P2
```

Üç partition ve üç consumer:

```text
consumer-a → P0
consumer-b → P1
consumer-c → P2
```

Üç partition ve beş consumer:

```text
consumer-a → P0
consumer-b → P1
consumer-c → P2
consumer-d → boşta
consumer-e → boşta
```

Aynı group içinde bir partition aynı anda yalnızca bir consumer tarafından aktif olarak tüketilir.

Farklı group'lar aynı eventleri bağımsız okuyabilir:

```text
order-service        → kendi offset'leri
notification-service → kendi offset'leri
analytics-service    → kendi offset'leri
```

---

## 3. Key neden önemlidir?

Kafka key partition seçiminde kullanılır.

```text
key = order-1
```

Aynı key, partition sayısı değişmediği ve standart partitioner kullanıldığı sürece aynı partition'a yönelir.

```text
order-1 CREATED → P1
order-1 PAID    → P1
order-1 SHIPPED → P1
```

Böylece aynı siparişe ait eventlerin partition içindeki sırası korunabilir.

Key kullanılmazsa producer kayıtları partition'lara dağıtabilir; aynı siparişin eventleri farklı partition'lara düşebilir.

Temel tasarım kararı:

```text
Kafka key = orderId
```

---

## 4. Kafka mesajı tüketilince silinir mi?

Hayır. Consumer'ın mesajı okuması veya offset commit etmesi mesajı silmez.

Kafka kaydı topic retention politikasına göre saklanır:

```text
Producer yazdı
    ↓
Consumer A okudu
    ↓
Consumer B daha sonra okuyabilir
    ↓
Yeni consumer group geçmişten replay yapabilir
```

Offset commit yalnızca consumer group'un yeniden başladığında nereden devam edeceğini kaydeder.

---

## 5. Docker Compose dosyası

`compose.yaml`:

```yaml
name: kafka-lab

services:
  kafka:
    image: apache/kafka:4.3.1
    container_name: kafka-lab
    hostname: kafka

    ports:
      - "9092:9092"

    environment:
      KAFKA_NODE_ID: 1
      KAFKA_PROCESS_ROLES: broker,controller
      KAFKA_CONTROLLER_QUORUM_VOTERS: 1@kafka:9093
      KAFKA_CONTROLLER_LISTENER_NAMES: CONTROLLER

      KAFKA_LISTENER_SECURITY_PROTOCOL_MAP: CONTROLLER:PLAINTEXT,INTERNAL:PLAINTEXT,EXTERNAL:PLAINTEXT
      KAFKA_LISTENERS: CONTROLLER://:9093,INTERNAL://:29092,EXTERNAL://:9092
      KAFKA_ADVERTISED_LISTENERS: INTERNAL://kafka:29092,EXTERNAL://localhost:9092
      KAFKA_INTER_BROKER_LISTENER_NAME: INTERNAL

      CLUSTER_ID: 4L6g3nShT-eMCtK--X86sw

      KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR: 1
      KAFKA_TRANSACTION_STATE_LOG_REPLICATION_FACTOR: 1
      KAFKA_TRANSACTION_STATE_LOG_MIN_ISR: 1
      KAFKA_SHARE_COORDINATOR_STATE_TOPIC_REPLICATION_FACTOR: 1
      KAFKA_SHARE_COORDINATOR_STATE_TOPIC_MIN_ISR: 1
      KAFKA_GROUP_INITIAL_REBALANCE_DELAY_MS: 0

      KAFKA_LOG_DIRS: /var/lib/kafka/data

    volumes:
      - kafka-data:/var/lib/kafka/data

    healthcheck:
      test: "/opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --list >/dev/null 2>&1 || exit 1"
      interval: 10s
      timeout: 5s
      retries: 10
      start_period: 20s

    restart: unless-stopped

volumes:
  kafka-data:
```

### İki farklı listener

Host makinede çalışan Spring Boot:

```text
localhost:9092
```

Aynı Compose ağına eklenecek başka container:

```text
kafka:29092
```

Kafka'nın client'a ilan ettiği adres erişilebilir olmalıdır. Bu yüzden `advertised.listeners` ayarı bağlantı sorunlarının en sık nedenlerinden biridir.

### Veri dizini

Resmî image içindeki veri yolu:

```text
/var/lib/kafka/data
```

Volume'u `/tmp/kraft-combined-logs` gibi hazırlanmamış bir dizine bağlamak, Kafka'nın non-root `appuser` kullanıcısı nedeniyle `AccessDeniedException` oluşturabilir.

---

## 6. Kafka'yı çalıştırma

```powershell
docker compose up -d
```

Durum:

```powershell
docker compose ps
```

Loglar:

```powershell
docker compose logs -f kafka
```

Beklenen durum:

```text
kafka-lab   Up ... (healthy)
```

---

## 7. Topic oluşturma

```powershell
docker exec kafka-lab `
  /opt/kafka/bin/kafka-topics.sh `
  --bootstrap-server localhost:9092 `
  --create `
  --topic orders `
  --partitions 3 `
  --replication-factor 1
```

Topic listesi:

```powershell
docker exec kafka-lab `
  /opt/kafka/bin/kafka-topics.sh `
  --bootstrap-server localhost:9092 `
  --list
```

Topic ayrıntısı:

```powershell
docker exec kafka-lab `
  /opt/kafka/bin/kafka-topics.sh `
  --bootstrap-server localhost:9092 `
  --describe `
  --topic orders
```

---

## 8. Console producer ile mesaj gönderme

```powershell
docker exec -it kafka-lab `
  /opt/kafka/bin/kafka-console-producer.sh `
  --bootstrap-server localhost:9092 `
  --topic orders `
  --property parse.key=true `
  --property "key.separator=|"
```

Mesajlar:

```text
order-1|CREATED
order-1|PAID
order-2|CREATED
order-1|SHIPPED
```

`Ctrl+C` ile çıkılır.

---

## 9. Console consumer ile mesaj okuma

```powershell
docker exec -it kafka-lab `
  /opt/kafka/bin/kafka-console-consumer.sh `
  --bootstrap-server localhost:9092 `
  --topic orders `
  --from-beginning `
  --property print.key=true `
  --property print.partition=true `
  --property print.offset=true
```

Örnek çıktı:

```text
Partition:1  Offset:0  order-1  CREATED
Partition:1  Offset:1  order-1  PAID
Partition:2  Offset:0  order-2  CREATED
Partition:1  Offset:2  order-1  SHIPPED
```

Partition numaraları ortamda farklı olabilir. Önemli olan aynı `orderId` değerinin aynı partition'a gitmesidir.

---

## 10. Durdurma ve sıfırlama

Container'ı durdur:

```powershell
docker compose down
```

Volume korunduğu için topic ve mesajlar saklanır.

Veriler dahil tamamen sıfırlamak:

```powershell
docker compose down -v
```

`-v` topic, event ve consumer offset verilerini kalıcı olarak siler.

---

## 11. Sık karşılaşılan sorunlar

### `AccessDeniedException: bootstrap.checkpoint.tmp`

Yanlış volume dizini veya kullanıcı izni problemidir.

Doğru kullanım:

```yaml
KAFKA_LOG_DIRS: /var/lib/kafka/data

volumes:
  - kafka-data:/var/lib/kafka/data
```

### Spring Boot broker'a bağlanamıyor

Host uygulaması için:

```yaml
spring:
  kafka:
    bootstrap-servers: localhost:9092
```

Container içindeki uygulama için:

```yaml
spring:
  kafka:
    bootstrap-servers: kafka:29092
```

### Üç partition olmasına rağmen üç farklı key aynı partition'a gitti

Bu mümkündür. Hash dağılımı küçük örneklerde dengeli olmak zorunda değildir. Partition sayısı paralellik kapasitesini belirler; her key'in farklı partition'a gideceğini garanti etmez.

---

## 12. Bu dersten kalması gerekenler

1. Kafka topic'i partition'lardan oluşur.
2. Ordering yalnızca partition içinde geçerlidir.
3. Key partition seçiminde kullanılır.
4. Aynı consumer group içindeki consumer'lar partition'ları paylaşır.
5. Mesajı okumak veya offset commit etmek mesajı silmez.
6. Host ve container client'ları farklı advertised listener adreslerine ihtiyaç duyar.
7. Yerel tek broker ayarları production için aynen kullanılmamalıdır.

## Tamamlanma kontrolü

- [x] Kafka container `healthy` durumda.
- [x] `orders` topic'i üç partition ile oluşturuldu.
- [x] Console producer ile key/value mesaj gönderildi.
- [x] Console consumer ile key, partition ve offset görüldü.
- [x] Aynı key'in aynı partition'a yöneldiği gözlemlendi.

## Kaynaklar

- [Apache Kafka Documentation](https://kafka.apache.org/documentation/)
- [Apache Kafka Docker Examples](https://github.com/apache/kafka/tree/trunk/docker/examples)

