# Gerçek Zamanlı Büyük Veri Tabanlı Adaptif Trafik Sinyal Kontrol Sistemi — Final Raporu

---

## Kapak Bilgileri

| Alan | Değer |
|---|---|
| Üniversite / Fakülte / Bölüm | Kocaeli Üniversitesi / Bilişim Sistemleri Mühendisliği |
| Ders | Yazılım Geliştirme – I, 2. Proje |
| Proje Başlığı | Gerçek Zamanlı Büyük Veri Tabanlı Adaptif Trafik Sinyal Kontrol Sistemi |
| Ekip Üyeleri (Ad Soyad — Öğrenci No) | Hamza Akdemir — 231307025, Eren Özdemir — 231307031 |
| Danışman / Ders Sorumlusu | Samet Diri |
| Teslim Tarihi | 25 Aralık 2026 |

---

## 1. Giriş ve Problem Tanımı

### 1.1 Problemin Arka Planı
Şehir içi ulaşım ağlarında yaygın olarak kullanılan **sabit zamanlı (fixed-time)** trafik sinyal kontrolü, kavşak faz sürelerini geçmiş ortalama trafik sayımlarına göre önceden sabitler. Bu yaklaşım, gün içi akışın dengeli ve öngörülebilir olduğu dönemlerde yeterli performans sunabilse de iki temel durumda yetersiz kalmaktadır:

1. **Ani talep dalgalanmaları (surge):** İş giriş-çıkış saatleri, toplu etkinlikler veya ana arterdeki geçici yoğunlaşmalar sırasında bir yönde uzun araç kuyrukları oluşurken, düşük yüklü kesişen yöne hâlâ sabit yeşil süre ayrılması kapasite israfına ve gereksiz bekleme sürelerine yol açar.
2. **Altyapı bozulmaları (disruption / şerit kapanması):** Kaza, yol çalışması veya yan yoldan beklenmedik yüksek katılım nedeniyle bir kavşakta darboğaz oluştuğunda sabit zamanlı planlar bu bozulmaya tepki veremez; oluşan kuyruk kısa mesafeli ardışık kavşaklara sıçrayarak koridor genelinde tıkanmaya neden olur.

### 1.2 Projenin Amacı ve Kapsamı
Bu projenin amacı, gerçek bir şehir içi koridordan (OpenStreetMap) türetilmiş birbirine bağlı en az 3 sinyalize kavşak üzerinde akan trafik telemetrisini gerçek zamanlı olarak işleyen, kural tabanlı **adaptif sinyal kontrolü** uygulayan ve bu yaklaşımı **sabit zamanlı kontrol** ile adil, tekrarlanabilir deney koşullarında karşılaştıran uçtan uca bir büyük veri akış sistemi geliştirmektir.

Sistem şu kapalı kontrol döngüsü ve izleme hattı üzerine kurulmuştur:

$$\text{SUMO} \xrightarrow{\text{TraCI}} \text{sumo-bridge} \xrightarrow{\text{Kafka: traffic.raw}} \text{Spark Structured Streaming} \xrightarrow{\text{Kafka: traffic.metrics}} \text{decision-service} \xrightarrow{\text{Kafka: traffic.control}} \text{sumo-bridge} \xrightarrow{\text{setProgram()}} \text{SUMO}$$

Buna paralel olarak ham şerit verileri (`traffic.raw`), pencere bazlı trafik göstergeleri (`traffic.metrics`) ve sinyal planı değişiklik onayları (`traffic.events`) **ClickHouse** veritabanına aktarılır ve **Grafana** üzerinden canlı olarak izlenir. Tüm bileşenler tek bir `docker compose up -d` komutuyla ayağa kalkacak biçimde konteynerize edilmiştir.

### 1.3 Bilinçli Tasarım Sınırı
Projede makine öğrenmesi veya pekiştirmeli öğrenme (ML/RL) modelleri **bilinçli olarak kullanılmamıştır**. Bunun yerine, her kararın neden alındığının denetlenebildiği, deterministik ve açıklanabilir bir **kural tabanlı karar motoru** tasarlanmıştır. Karar mekanizması; şerit sayısıyla ağırlıklandırılmış kuyruk hesabı, sinyal çevrimi ölçeğinde kayan ortalama, eşik + ardışık pencere onayı, hysteresis (giriş/çıkış tampon bandı), yön baskınlık oranı ve minimum bekleme süresi bileşenlerinden oluşur. Ayrıca sorumluluk ayrımı gereği karar mantığı Spark içinde değil, tamamen bağımsız bir `decision` servisinde konumlandırılmıştır.

### 1.4 Araştırma Soruları
1. **Normal ve dengeli trafikte (`s0_normal`):** Adaptif kontrol gereksiz plan değişikliklerinden kaçınarak sabit zamanlı kontrole yakın veya tutarlı bir davranış sergiliyor mu?
2. **Ani talep artışında (`s1_surge`) ve şerit kapanması/bozulmada (`s2_closure`):** Kural tabanlı adaptif sinyal kontrolü; ortalama bekleme süresi, seyahat süresi, zaman kaybı, duruş sayısı, kuyruk uzunluğu ve throughput (tamamlanan araç/saat) metriklerinde sabit zamanlı kontrole kıyasla ne ölçüde iyileşme sağlıyor?
3. **Sistem performansı:** `SUMO → Kafka → Spark → Decision → SUMO` akış boru hattının uçtan uca gecikmesi (ortalama, medyan, p95), kayıt işleme hızı ve akış sürekliliği gerçek zamanlı kontrol için yeterli midir?

---

## 2. Seçilen Gerçek Konum

### 2.1 Koridor Seçimi ve Coğrafi Sınırlar
Çalışma alanı olarak Kocaeli ili İzmit merkezinde yer alan **Gazi Mustafa Kemal Bulvarı (Yenişehir – Yahya Kaptan aksı)** seçilmiştir. OpenStreetMap (OSM) üzerinden indirilen alanın coğrafi sınır koordinatları (WGS84 bounding box) aşağıda verilmiştir:

- **Güney Enlem (`south`):** `40.7640`
- **Batı Boylam (`west`):** `29.9525`
- **Kuzey Enlem (`north`):** `40.7705`
- **Doğu Boylam (`east`):** `29.9705`

### 2.2 Kavşakların Seçim Gerekçesi
Koridor üzerinde batıdan doğuya doğru art arda sıralanan 3 sinyalize kavşak (`J1`, `J2`, `J3`) seçilmiştir. Bu kavşakların tercih edilme nedenleri şunlardır:

- **Doğrudan etkileşimli ardışık geometri:** `J1` ile `J2` arası yaklaşık **197 m**, `J2` ile `J3` arası yaklaşık **432 m** olup toplam koridor uzunluğu yaklaşık **628 m**'dir. Bu mesafeler, özellikle orta kavşakta (`J2`) biriken kuyruğun komşu kavşaklardaki akışı doğrudan etkilemesine olanak tanır.
- **Ana arter ve yan yol dengesi:** Gazi Mustafa Kemal Bulvarı doğu–batı (`E`/`W`) ekseninde her üç kavşakta da 2'şer şeritli ana taşıyıcı aks olarak işlev görürken, kuzey–güney (`N`/`S`) ekseninde Kavaklar Cd., Adnan Menderes Blv. ve Şehit Selçuk Gökdağ Sk. gibi 1–2 şeritli kesişen yollar bulunmaktadır. Bu yapı hem ana aks yoğunluğunu (`s1_surge`) hem de yan yol baskısı + şerit daralmasını (`s2_closure`) gerçekçi biçimde sınamaya uygundur.
- **Kontrollü ağ boyutu:** Aşırı büyük bir şehir haritası yerine hedefli bir koridor seçilmesi, `SIM_SPEED = 5` hızında 18 tam deney koşusunun kararlı ve tekrarlanabilir biçimde yürütülmesini sağlar.

### 2.3 Kavşak Özeti Tablosu

| Kavşak ID | Gerçek Kavşak / Cadde Adı | Koordinat (Enlem, Boylam) | Yaklaşım Şerit Sayıları (`N / S / E / W`) | Sonraki Kavşağa Mesafe (m) |
|---|---|---|---|---|
| `J1` | Gazi Mustafa Kemal Blv. × Kavaklar Cd. | `40.767188, 29.955662` | `N: 1, S: 2, E: 2, W: 2` (toplam 7 şerit) | ~197 m (`J1 → J2`) |
| `J2` | Gazi Mustafa Kemal Blv. × Adnan Menderes Blv. | `40.767259, 29.958000` | `N: 1, S: 1, E: 2, W: 2` (toplam 6 şerit) | ~432 m (`J2 → J3`) |
| `J3` | Gazi Mustafa Kemal Blv. × Şehit Selçuk Gökdağ Sk. | `40.767811, 29.963076` | `N: 1, S: 1, E: 2, W: 2` (toplam 6 şerit) | — |

![Şekil 1 — İzmit koridorunun OpenStreetMap görünümü ve SUMO ağı](figures/sekil1_harita.png)

*Şekil 1 — Seçilen İzmit koridoru: (a) OpenStreetMap görünümü (© OpenStreetMap katkıcıları, ODbL), (b) aynı alanın SUMO ağı (`sumo-gui`). `J1`, `J2` ve `J3` kontrol edilen kavşaklardır.*

---

## 3. Veri ve Senaryo Hazırlama

### 3.1 OSM'den SUMO Ağına Dönüştürme ve Temizleme
OpenStreetMap'ten dışa aktarılan `networks/izmit/map.osm` dosyası, `networks/izmit/scripts/build_izmit.py` betiği aracılığıyla Eclipse SUMO `netconvert` aracı kullanılarak yol ağına dönüştürülmüştür. Kullanılan başlıca `netconvert` bayrakları şunlardır:

- `--tls.guess-signals true`, `--tls.join true`, `--tls.join-dist 35`: Sinyalize kavşakların belirlenmesi ve yakın ikiz ışıkların 35 m eşiğiyle birleştirilmesi.
- `--junctions.join true`, `--junctions.join-dist 25`: Karmaşık bölünmüş yol kesişimlerinin 25 m eşiğiyle tek kavşak düğümünde birleştirilmesi.
- `--geometry.remove true`, `--remove-edges.isolated true`: Gereksiz ara düğümlerin ve bağlantısız kenarların temizlenmesi.
- `--keep-edges.by-vclass passenger`: Yalnızca binek araç (`passenger`) erişimine açık yolların tutulması.
- `--output.street-names true`, `--no-turnarounds.tls true`, `--ramps.guess true`: Cadde adlarının korunması, ışıklı kavşaklarda gerçekçi olmayan U dönüşlerinin kapatılması ve bağlantı kollarının düzeltilmesi.

Ham ağ (`net_raw.net.xml`) üretildikten sonra `build_izmit.py` betiği hedef 3 kavşağa en yakın trafik ışığı kümelerini bularak orijinal uzun OSM kimliklerini (`joinedS_...`, `cluster_...`) okunabilir **`J1`**, **`J2`** ve **`J3`** kimliklerine dönüştürmüş ve nihai `networks/izmit/net.net.xml` dosyasını oluşturmuştur. Aynı betik, her kontrollü şeridin kavşağa giriş yön vektörünü analiz ederek şeritleri `N`, `S`, `E`, `W` yaklaşımlarına eşlemiş ve `networks/izmit/config.yaml` dosyasına kaydetmiştir.

### 3.2 Önceden Tanımlı Sinyal Planları
Her üç kavşak için `networks/izmit/tls_programs.add.xml` dosyasında üç adet statik sinyal programı tanımlanmıştır. Sabit zamanlı mod (`CONTROL_MODE=fixed`) tüm simülasyon boyunca yalnızca `normal` planında kalır; adaptif mod (`CONTROL_MODE=adaptive`) ise karar servisinden gelen komutlara göre `traci.trafficlight.setProgram()` çağrısıyla bu üç plan arasında geçiş yapar.

| Plan ID | Doğu–Batı (D-B) Yeşil | Kuzey–Güney (K-G) Yeşil | Sarı Faz (`J1, J2` / `J3`) | Toplam Çevrim (`J1, J2` / `J3`) | Kullanım Amacı |
|---|---|---|---|---|---|
| `normal` | 30 sn | 30 sn | 4 sn / 3 sn | 68 sn / 66 sn | Dengeli trafik ve sabit zamanlı temel (baseline) |
| `ns_prio` | 20 sn | 40 sn | 4 sn / 3 sn | 68 sn / 66 sn | Kuzey–Güney yaklaşımı yoğunlaştığında öncelik |
| `ew_prio` | 40 sn | 20 sn | 4 sn / 3 sn | 68 sn / 66 sn | Doğu–Batı ana koridoru yoğunlaştığında öncelik |

Tüm planlarda **sarı fazlar (3–4 sn) güvenlik gerekçesiyle korunmuş** ve toplam çevrim süresi 66–68 sn bandında sabit tutulmuştur. Böylece öncelik planları bir eksene +10 sn ek yeşil verirken karşı eksenden 10 sn kısar; aşırı asimetrik sürelerin karşı yönde kilitlenmeye (starvation) yol açması önlenir.

### 3.3 Sentetik ve Tekrarlanabilir Trafik Üretimi
Rota dosyaları `networks/izmit/scripts/generate_scenarios.py` betiğiyle üretilmiştir. Tüm araç akışları binek araç profili (`accel="2.6"`, `decel="4.5"`, `sigma="0.5"`, `length="4.5"`, `minGap="2.5"`, `maxSpeed="13.89" m/s`, `departLane="best"`, `departSpeed="max"`) ve **`probability`** özniteliğiyle tanımlanmıştır. Bu sayede rota dosyaları sabit kalırken SUMO'ya verilen `--seed` değeri değiştirildiğinde istatistiksel olarak bağımsız ancak birebir tekrarlanabilir araç varış serileri elde edilir.

Pilot kalibrasyon koşularında temel akışların kavşakları yeterince zorlamadığı gözlemlendiğinden, `generate_scenarios.py` içinde tüm akış olasılıklarına **`DEMAND_SCALE = 1.5`** çarpanı uygulanarak gerçekçi kuyruk oluşumu sağlanmıştır. Her senaryo `0–3600` simülasyon saniyesi (1 saat), `step-length = 1` sn ve `time-to-teleport = 300` sn ayarlarıyla `.sumocfg` dosyalarına bağlanmıştır.

### 3.4 Üç Senaryonun Tanımı ve Akış Parametreleri

| Senaryo | Amaç ve Zaman Aralığı | Ek Akış / Bozulma Mekanizması |
|---|---|---|
| **S0 (`s0_normal`)** | 0–3600 sn boyunca tüm yönlerde dengeli normal trafik | Ek akış veya şerit kapanması yok. |
| **S1 (`s1_surge`)** | 900–1800 sn arasında ana koridorda (D-B) ani talep artışı | `ew_west_to_east_surge` (`p = 0.3600`, toplam `0.5700`, ~2.7×) ve `ew_east_to_west_surge` (`p = 0.3000`, toplam `0.5100`, ~2.4×). |
| **S2 (`s2_closure`)** | 900–2400 sn arasında `J2` kavşağında (Adnan Menderes Blv.) bozulma | K-G yan yollarından yoğun katılım (`ns_j2_n_surge` ve `ns_j2_s_surge`, her biri `p = 0.3300`, toplam `0.4500`, ~3.75×) **ve** `scenarios/s2_closure.add.xml` rerouter tanımıyla `193786250#7_0` sağ şeridinin binek araçlara kapatılması (`disallow="passenger"`). |

**Ölçeklenmiş (`DEMAND_SCALE = 1.5`) Akış Olasılıkları Özeti:**

| Akış ID | Eksen / Kavşak | Zaman Aralığı (sim-sn) | S0 (`s0_normal`) | S1 (`s1_surge`) | S2 (`s2_closure`) |
|---|---|---|---|---|---|
| `ew_west_to_east` | Ana koridor (W → E) | 0–3600 | `0.2100` | `0.2100` | `0.2100` |
| `ew_east_to_west` | Ana koridor (E → W) | 0–3600 | `0.2100` | `0.2100` | `0.2100` |
| `ns_j1_n_base` / `ns_j1_s_base` | `J1` yan yol (N / S) | 0–3600 | `0.0900` / `0.0900` | `0.0900` / `0.0900` | `0.0900` / `0.0900` |
| `ns_j2_n_base` / `ns_j2_s_base` | `J2` yan yol (N / S) | 0–3600 | `0.1200` / `0.1200` | `0.1200` / `0.1200` | `0.1200` / `0.1200` |
| `ns_j3_n_base` / `ns_j3_s_base` | `J3` yan yol (N / S) | 0–3600 | `0.0750` / `0.0750` | `0.0750` / `0.0750` | `0.0750` / `0.0750` |
| `ew_west_to_east_surge` | Ana koridor (W → E) | 900–1800 | — | `0.3600` | — |
| `ew_east_to_west_surge` | Ana koridor (E → W) | 900–1800 | — | `0.3000` | — |
| `ns_j2_n_surge` / `ns_j2_s_surge` | `J2` yan yol (N / S) | 900–2400 | — | — | `0.3300` / `0.3300` |
| `j2_lane_closure` (`rerouter`) | `J2` W girişi (`193786250#7_0`) | 900–2400 | — | — | Sağ şerit kapalı |

---

## 4. Yazılım Mimarisi

### 4.1 Kapalı Döngü Mimari Diyagramı
![Şekil 2 — Kapalı döngü sistem mimarisi ve veri akışı](figures/sekil2_mimari.png)

*Şekil 2 — Ekip tarafından çizilen kapalı döngü sistem mimarisi ve veri akışı. Düz oklar kontrol döngüsünü, kesikli oklar kayıt ve izleme akışını gösterir. Sabit modda karar servisi komut göndermez, kararı yalnızca `traffic.events` konusuna kaydeder.*

### 4.2 Kritik Mimari Kararlar
1. **Tek TraCI bağlantısı kuralı:** SUMO'nun TraCI sunucusuna yalnızca `sumo-bridge` servisi bağlanır. Aynı simülasyon adımında hem şerit telemetrisi okunup `traffic.raw`'a yazılır hem de `traffic.control` konusu bloklamayan (`non-blocking`) biçimde yoklanarak gelen kararlar `setProgram()` ile uygulanır. Bu tasarım, iki ayrı servisin TraCI üzerinden çakışmasını engeller.
2. **Sorumluluk ayrımı (Spark sadece hesaplar):** `spark` servisi yalnızca kayan/sabit pencereli istatistikleri hesaplar; sinyal planı kararı tamamen bağımsız `decision` servisinde üretilir.
3. **Koddan ayrıştırılmış yapılandırma ve taşınabilirlik:** Tüm çalışma parametreleri `.env` ve ağa özel `networks/<ag>/config.yaml` dosyalarından okunur. Kod içinde hiçbir mutlak dosya yolu veya sabit eşik gömülü değildir; başka bir şehir koridoru yalnızca `networks/<yeni-ag>/` klasörü eklenip `NETWORK_DIR` değiştirilerek çalıştırılabilir.
4. **Tek komutla kurulum ve kaynak sınırlandırması:** Tüm konteyner sürümleri `docker-compose.yml` ve Dockerfile'larda sabitlenmiştir. 6–8 GB Docker RAM sınırında kararlı çalışabilmek için servis bellek limitleri tanımlanmıştır (`kafka: 768 MB`, `kafka-init: 384 MB`, `clickhouse: 1536 MB`, `grafana: 512 MB`, `spark: 2048 MB`, `decision: 384 MB`, `sumo-bridge: 768 MB`).
5. **Görsel simülasyon ve demo desteği:** `experiments/run_gui.ps1` betiği; Kafka, Spark, karar servisi, ClickHouse ve Grafana'yı Docker'da çalıştırırken `sumo-bridge`'i yerel makinede `SUMO_BINARY=sumo-gui` ve `KAFKA_BOOTSTRAP=localhost:19092` ile başlatarak sinyal değişikliklerinin hem `sumo-gui` penceresinde hem de Grafana'da eş zamanlı izlenmesini sağlar.

### 4.3 Servislerin Sorumlulukları

| Servis | İmaj / Teknoloji | Sorumluluk |
|---|---|---|
| `kafka` | `apache/kafka:3.8.0` (KRaft) | Zookeeper'sız tek broker mesaj aracısı; dahili `kafka:9092`, harici `localhost:19092`. |
| `kafka-init` | `apache/kafka:3.8.0` | `traffic.raw`, `traffic.metrics`, `traffic.control`, `traffic.events` konularını 3 partition ile oluşturup çıkar. |
| `sumo-bridge` | `python:3.11-slim-bookworm` + `eclipse-sumo 1.29.0` + `traci` | Headless SUMO'yu başlatır, her 1 sim-sn'de şerit verilerini `traffic.raw`'a gönderir, `traffic.control` komutlarını uygular ve `traffic.events`'e onay yazar. |
| `spark` | `apache/spark:3.5.1-python3` + `spark-sql-kafka-0-10_2.12:3.5.1` | `traffic.raw` akışını `event_time` üzerinde 10 sn tumbling pencere + 2 sn watermark + 1 sn trigger ile özetler, `foreachBatch` içinde `emitted_at` damgalayıp `traffic.metrics`'e yazar. |
| `decision` | `python:3.11-slim` + `confluent-kafka 2.5.3` | `traffic.metrics` verilerini kavşak bazında birleştirir, eşik/hysteresis/kayan ortalama kurallarını değerlendirir; `adaptive` modda `traffic.control`'e, `fixed` modda `traffic.events`'e yazar. |
| `clickhouse` | `clickhouse/clickhouse-server:24.8` | Kafka Engine + Materialized View ile 3 konuyu `traffic.raw`, `traffic.metrics`, `traffic.decisions` MergeTree tablolarına sürekli aktarır. |
| `grafana` | `grafana/grafana:11.2.0` + `grafana-clickhouse-datasource` | Provisioning dosyalarıyla otomatik kurulan canlı izleme panolarını `http://localhost:3000` adresinde sunar. |

### 4.4 Kafka Konu Şemaları ve Zaman Modeli
Tüm Kafka mesajları JSON formatında ve kavşak bazında sıralama garantisi için **`key = tls_id`** anahtarıyla yayınlanır:

- **`traffic.raw`:** `{run_id, tls_id, lane_id, approach, sim_time, event_time, ts_wall, halting, speed, occupancy, waiting, veh}`
- **`traffic.metrics`:** `{run_id, tls_id, approach, window_start, window_end, sim_time_end, queue_avg, queue_max, wait_avg, speed_avg, occ_avg, veh_avg, n_records, last_ts_wall, emitted_at}`
  - `window_start` ve `window_end` alanları Spark tarafından `unix_millis(...)` ile **epoch milisaniye (`Int64`)** olarak üretilir; bu sayede ClickHouse ve Python tüketicileri arasında tip uyumu sağlanır.
- **`traffic.control`:** `{run_id, tls_id, old_program, new_program, level, reason, window_last_ts, emitted_at, decided_at, sim_time, applied: false}`
- **`traffic.events`:** `{run_id, tls_id, old_program, new_program, reason, window_last_ts, emitted_at, decided_at, applied_at, sim_time, mode, applied}`

**Çift Zaman Ekseni:**
- **Simülasyon zamanı (`event_time = run_start + sim_time`):** Simülasyon gerçek zamandan `SIM_SPEED = 5` kat hızlı çalıştığından, Spark pencerelemesi gerçek saat yerine `event_time` üzerinde yürütülür.
- **Gerçek duvar saati (`ts_wall`, `emitted_at`, `decided_at`, `applied_at`):** Uçtan uca sistem gecikmesi ve ara adım kırılımları gerçek duvar saati damgalarıyla ölçülür:
  - Spark adımı: $t_1 - t_0 = \text{emitted\_at} - \text{window\_last\_ts}$
  - Karar adımı: $t_2 - t_1 = \text{decided\_at} - \text{emitted\_at}$
  - Uygulama adımı: $t_3 - t_2 = \text{applied\_at} - \text{decided\_at}$
  - **Uçtan uca gecikme:** $t_3 - t_0 = \text{applied\_at} - \text{window\_last\_ts}$

### 4.5 ClickHouse Depolama ve Grafana Canlı İzleme
`clickhouse/init.sql` dosyası `traffic` veritabanı altında üç MergeTree tablosu (`raw`, `metrics`, `decisions`), bunları besleyen üç Kafka Engine tablosu (`*_kafka`, `kafka_skip_broken_messages = 100`) ve üç Materialized View (`*_mv`) oluşturur. `traffic.decisions_mv` görünümü, kayıt eklenirken `spark_latency_s`, `decision_latency_s`, `apply_latency_s` ve `e2e_latency_s` sütunlarını otomatik olarak hesaplar.

Grafana, `grafana/provisioning/` altındaki veri kaynağı (`clickhouse.yaml`) ve pano (`adaptive-traffic.json`, UID: `adaptive-traffic-live`) tanımlarıyla elle ayar gerektirmeden açılır. Panoda 6 zorunlu gereksinimi kapsayan toplam 9 panel bulunur:
1. Kavşakların Anlık Yoğunluk Durumu (`stat`)
2. Her Kavşakta Seçili Sinyal Planı (`stat`)
3. Kuyruk Uzunluğu Zaman Serisi (`timeseries`)
4. Bekleme Süresi Zaman Serisi (`timeseries`)
5. Kontrol Değişiklikleri Zaman Çizelgesi (`state-timeline`)
6. Son Kontrol Kararları (`table`)
7. Uçtan Uca Gecikme ve Ara Adımlar (`timeseries`)
8. Kayıt / Saniye — Sistem Sağlığı (`timeseries`)
9. Uçtan Uca Gecikme Dağılımı — Ort / p50 / p95 (`stat`)

![Şekil 3 — Grafana canlı izleme panosu](figures/sekil3_grafana.png)

*Şekil 3 — Grafana izleme panosu: `s1_surge` senaryosu, adaptif mod, seed 1 ile yapılan kurulum doğrulama koşusu. Bu koşu, 18 resmi deney koşusuna dahil değildir.*

---

## 5. Threshold (Eşik) Mantığı ve Karar Algoritması

Karar algoritması `services/decision/decision.py` içinde `WindowAggregator` ve `DecisionEngine` sınıflarıyla Kafka katmanından bağımsız ve birim test edilebilir biçimde uygulanmıştır. Her `(run_id, tls_id)` çifti için ayrı durum (`IntersectionState`) tutulur.

### 5.1 Pencere Birleştirme ve Şerit Ağırlıklı Kuyruk Hesabı
`WindowAggregator`, `traffic.metrics` konusundan gelen yaklaşım (`N, S, E, W`) kayıtlarını `(run_id, tls_id, window_end)` kovalarında birleştirir. Bir pencere şu üç koşuldan biri gerçekleştiğinde kapatılır: (1) kavşağın beklenen tüm yaklaşımları geldiğinde, (2) aynı kavşak için daha yeni bir `window_end` geldiğinde veya (3) pencerenin ilk kaydından itibaren `window_flush_timeout_sec = 2.5 sn` geçtiğinde.

Spark, `queue_avg` metriğini yaklaşım içindeki **şerit başına ortalama duran araç sayısı** olarak hesapladığından, 2 şeritli ana arter yaklaşımları ile 1 şeritli yan yol yaklaşımlarını adil karşılaştırabilmek için `WindowAggregator` her yaklaşımın kuyruğunu `config.yaml`'dan okunan şerit sayısıyla (`lane_count`) çarparak eksen toplamlarını elde eder:

$$Q_{\text{NS}} = \sum_{a \in \{N, S\}} \text{queue\_avg}(a) \cdot L(\text{tls}, a), \qquad Q_{\text{EW}} = \sum_{a \in \{E, W\}} \text{queue\_avg}(a) \cdot L(\text{tls}, a)$$

$$W_{\text{NS}} = \max_{a \in \{N, S\}} \text{wait\_avg}(a), \qquad W_{\text{EW}} = \max_{a \in \{E, W\}} \text{wait\_avg}(a)$$

### 5.2 Çevrim Ölçekli Kayan Ortalama (`smoothing_windows = 6`)
Tek bir 10 sn'lik pencere, kavşağın 30 sn'lik kırmızı fazının sonuna denk geldiğinde gerçek talep dengeli olsa dahi yüksek kuyruk bildirebilmektedir. Bunu önlemek için `DecisionEngine`, her eksenin son `smoothing_windows = 6` penceresinin (**60 sim-sn**, yaklaşık 1 tam sinyal çevrimi) kayan ortalamasını alır (`eff_q_ns`, `eff_q_ew`, `eff_w_ns`, `eff_w_ew`) ve baskın değerleri hesaplar:

$$q = \max(\text{eff\_q\_ns}, \text{eff\_q\_ew}), \qquad w = \max(\text{eff\_w\_ns}, \text{eff\_w\_ew})$$

### 5.3 Yoğunluk Seviyeleri ve Kalibre Edilmiş Eşik Parametreleri
İzmit koridoru için pilot koşularla kalibre edilip `networks/izmit/config.yaml` içine yerleştirilen nihai parametreler aşağıdadır:

| Parametre | Değer (`config.yaml`) | Görevi |
|---|---|---|
| `low_queue_max` / `low_wait_max` | `2.5` araç / `40.0` sn | **DÜŞÜK (LOW)** seviyesi: `q < 2.5` **ve** `w < 40.0` |
| `q_high` / `wait_high` | `7.0` araç / `150.0` sn | **YÜKSEK (HIGH)** giriş koşulu: `q >= 7.0` **veya** `w >= 150.0` |
| `q_high_exit` / `wait_high_exit` | `4.0` araç / `90.0` sn | **Hysteresis çıkışı:** `HIGH` durumundan çıkmak için `q <= 4.0` **ve** `w <= 90.0` olmalı |
| `n_consec` | `2` pencere | **Ardışık pencere onayı:** `HIGH` durumuna geçmek için üst üste 2 pencerede yüksek eşik aşımı gerekir |
| `min_hold_sec` | `120` sim-sn | **Minimum bekleme süresi:** Bir plan değişikliğinden sonra en az 120 sim-sn yeni değişiklik yapılmaz |
| `smoothing_windows` | `6` pencere (60 sn) | Sinyal çevrimi ölçeğinde kayan ortalama |
| `direction_ratio` | `1.3` | `normal` plandan öncelik planına geçmek için baskın eksenin diğer eksene minimum oranı |
| `flip_q_high` / `flip_ratio` | `12.0` araç / `1.8` | Bir öncelik planındayken doğrudan karşı öncelik planına geçiş için ek güvenlik eşiği |

### 5.4 Hedef Plan Seçimi ve Durum Makinesi
1. **`LOW` durumu:** Hedef plan `normal` olarak seçilir.
2. **`MEDIUM` durumu:** Mevcut plan korunur; böylece kuyruk henüz dağılmadan öncelik planından erken çıkış engellenir.
3. **`HIGH` durumu:**
   - Mevcut plan `normal` ise, ancak bir eksen diğerinin en az `direction_ratio = 1.3` katı kuyruğa sahipse ilgili öncelik planına (`ew_prio` veya `ns_prio`) geçilir; iki eksen de dengeli biçimde yoğunsa bir yönü aç bırakmamak için `normal` korunur.
   - Mevcut plan zaten bir öncelik planıysa (`ew_prio` veya `ns_prio`), doğrudan karşı öncelik planına atlamak için karşı eksenin hem `opp_q >= flip_q_high (12.0)` hem de `opp_q > cur_q * flip_ratio (1.8)` koşullarını sağlaması gerekir; aksi hâlde mevcut öncelik planı korunur.
4. **Minimum bekleme (`min_hold_sec = 120 sn`):** Hedef plan mevcut plandan farklı olsa dahi son değişiklikten bu yana 120 sim-sn geçmediyse değişiklik ertelenir.
5. **`fixed` mod davranışı:** Karar motoru aynı eşik ve durum makinesini çalıştırır, ancak `traffic.control`'e komut göndermez; bunun yerine `traffic.events` konusuna `mode = "fixed"`, `applied = false` kaydı düşer.

```mermaid
stateDiagram-v2
    [*] --> LOW: Başlangıç (normal)
    LOW --> MEDIUM: q >= 2.5 veya w >= 40.0
    LOW --> MEDIUM: HIGH koşulu (high_count = 1 < 2)
    MEDIUM --> LOW: q < 2.5 ve w < 40.0 (high_count = 0)
    MEDIUM --> HIGH: Ardışık N_CONSEC = 2 pencerede\nq >= 7.0 veya w >= 150.0
    HIGH --> HIGH: Hysteresis koruması\n(q > 4.0 veya w > 90.0)
    HIGH --> MEDIUM: q <= 4.0 ve w <= 90.0\n(LOW değilse mevcut plan korunur)
    HIGH --> LOW: q < 2.5 ve w < 40.0\n(hedef: normal)
```

*Şekil 4 — `DecisionEngine` yoğunluk seviyesi durum geçiş diyagramı (tüm plan değişiklikleri ayrıca `min_hold_sec = 120` sim-sn kilidine tabidir).*

---

## 6. Deneysel Tasarım

### 6.1 Tam Faktöriyel Deney Matrisi ve Out-of-Sample Seed Seçimi
Performans karşılaştırması **3 senaryo** (`s0_normal`, `s1_surge`, `s2_closure`) × **2 kontrol modu** (`fixed`, `adaptive`) × **3 seed** (`4`, `5`, `6`) = **18 resmi koşu** üzerinden tasarlanmıştır.

**Seed Seçiminin Yöntemsel Gerekçesi:** Geliştirme aşamasındaki pilot koşularda talep çarpanı (`DEMAND_SCALE = 1.5`) yalnızca **seed 1** üzerinde belirlenmiş, karar servisi eşikleri (`config.yaml`) ise **seed 1 ve seed 2** üzerinde ayarlanmıştır. Aynı seed'ler üzerinde nihai ölçüm yapmak parametrelerin o rastgele dizilere aşırı uyum sağlaması (overfitting) nedeniyle sonuçları gerçekte olduğundan iyimser gösterebileceğinden, resmi deney matrisinde kalibrasyon sırasında hiç görülmemiş **seed 4, 5 ve 6** kullanılmıştır (*out-of-sample* değerlendirme).

### 6.2 Adil Karşılaştırma ve Otomasyon Koşulları
Deneyler `experiments/run_all.ps1` (ve Linux/macOS karşılığı `experiments/run_all.sh`) betiğiyle otomatik yürütülür. Adil karşılaştırma şu kurallarla güvence altına alınmıştır:

- Her `(senaryo, seed)` çifti için `fixed` ve `adaptive` koşularında birebir aynı ağ (`net.net.xml`), rota dosyası, ek dosyalar, başlangıç planı (`normal`), simülasyon süresi (`SIM_END = 3600` sim-sn) ve hız (`SIM_SPEED = 5`) kullanılır.
- `fixed` mod koşuları da aynı Kafka → Spark → Decision → ClickHouse boru hattından geçer; yalnızca `setProgram()` uygulanmaz. Böylece iki modun sistem yükü ve akış davranışı da karşılaştırılabilir.
- Her koşu başlamadan önce `spark` servisi temiz checkpoint ile (`CLEAN_CHECKPOINT_ON_START=true`) ve `decision` servisi o koşunun `CONTROL_MODE` ve benzersiz `RUN_ID` (`${SCENARIO}_${CONTROL_MODE}_seed${SEED}`) değerleriyle yeniden başlatılır; servislerin hazır olduğu loglardan doğrulanır.
- Her koşu sonunda SUMO çıktıları `results/<RUN_ID>/` altında `tripinfo.xml`, `summary.xml` ve `queue.xml` olarak kaydedilir; yarım kalmış dosyalar otomatik tespit edilir.

### 6.3 Ölçülen Metrikler ve İyileşme Formülleri

| Boyut | Metrik | Kaynak | Raporlama Biçimi |
|---|---|---|---|
| Trafik | Ortalama bekleme süresi (`waitingTime`) | `tripinfo.xml` | 3 seed ort. ± std (sn/araç) |
| Trafik | Ortalama seyahat süresi (`duration`) ve zaman kaybı (`timeLoss`) | `tripinfo.xml` | 3 seed ort. ± std (sn/araç) |
| Trafik | Ortalama duruş sayısı (`waitingCount`) | `tripinfo.xml` | 3 seed ort. ± std (duruş/araç) |
| Trafik | Throughput (`arrived`) | `summary.xml` | 3 seed ort. ± std (araç/saat) |
| Trafik | Ortalama / maksimum kuyruk uzunluğu | `queue.xml` ve ClickHouse `traffic.metrics` | 3 seed ort. ± std (m ve araç) |
| Trafik | Ortalama hız (`speed_avg`) | ClickHouse `traffic.metrics` | 3 seed ort. ± std (m/sn) |
| Sistem | Uçtan uca gecikme ve ara adımlar (Spark, karar, uygulama) | ClickHouse `traffic.decisions` (`sql/system_metrics.sql`) | Ortalama, medyan (p50), p95 (sn) |
| Sistem | Akış hızı (kayıt/sn) ve akış sürekliliği | ClickHouse `traffic.raw` | Ort., p50, p95; gelen/beklenen oranı (%) |

**Yüzde İyileşme Hesabı (`analysis/compare.py`):**
- Düşük olması iyi olan metrikler (bekleme süresi, seyahat süresi, zaman kaybı, duruş sayısı, kuyruk uzunluğu):
  $$\text{İyileşme (\%)} = \frac{\text{Sabit} - \text{Adaptif}}{\text{Sabit}} \times 100$$
- Yüksek olması iyi olan metrikler (throughput, ortalama hız):
  $$\text{İyileşme (\%)} = \frac{\text{Adaptif} - \text{Sabit}}{\text{Sabit}} \times 100$$

### 6.4 Test Ortamı ve Donanım Özellikleri

| Bileşen | Değer |
|---|---|
| İşletim Sistemi | Microsoft Windows 11 Home (10.0.26300, Build 26300) |
| İşlemci (CPU) | AMD Ryzen 7 8845HS w/ Radeon 780M Graphics (8 çekirdek / 16 iş parçacığı) |
| Toplam RAM / Docker'a Ayrılan RAM | 31.3 GB toplam / 8 GB Docker RAM sınırı |
| Docker Desktop / Engine Sürümü | Docker version 29.10.1, build c48360f |

---

## 7. Sonuçlar

Bu bölümdeki tüm sayısal sonuçlar, 3 senaryo × 2 kontrol modu × 3 görülmemiş seed (`4`, `5`, `6`) olmak üzere tamamlanan **18 resmi koşunun** `analysis/output/` altında üretilen CSV özetlerinden (`comparison_summary.csv`, `summary_vehicles_teleports.csv`, `system_metrics.csv`, `system_metrics_decisions_sql.csv`, `system_metrics_rps_sql.csv`) ve grafiklerinden alınmıştır. İyileşme sütununda pozitif (`+`) değer adaptif kontrol lehine iyileşmeyi, negatif (`-`) değer ise sabit zamanlı kontrole göre kötüleşmeyi gösterir.

### 7.1 Trafik Performansı Karşılaştırması (3 Seed Ortalaması ± Std)

| Senaryo | Metrik | Sabit Zamanlı (`fixed`) | Adaptif (`adaptive`) | İyileşme (%) |
|---|---|---|---|---|
| `s0_normal` | Ort. Bekleme Süresi (sn/araç) | `18.63 ± 0.42` | `19.22 ± 0.33` | `-3.16%` |
| `s0_normal` | Ort. Seyahat Süresi (sn/araç) | `83.61 ± 0.85` | `84.55 ± 0.03` | `-1.13%` |
| `s0_normal` | Ort. Zaman Kaybı — `timeLoss` (sn/araç) | `34.39 ± 0.44` | `34.61 ± 0.38` | `-0.64%` |
| `s0_normal` | Ort. Duruş Sayısı (duruş/araç) | `1.08 ± 0.00` | `1.03 ± 0.01` | `+4.46%` |
| `s0_normal` | Throughput (araç/saat) | `3415.28 ± 47.60` | `3370.27 ± 47.66` | `-1.32%` |
| `s0_normal` | Ort. Kuyruk Uzunluğu (XML, m) | `128.90 ± 3.43` | `130.09 ± 2.30` | `-0.93%` |
| `s0_normal` | Maks. Kuyruk Uzunluğu (XML, m) | `480.27 ± 66.38` | `414.35 ± 27.04` | `+13.73%` |
| `s0_normal` | Ort. / Maks. Kuyruk (ClickHouse, araç) | `0.83 ± 0.02` / `9.00 ± 1.00` | `0.85 ± 0.03` / `10.33 ± 1.53` | `-2.31%` / `-14.81%` |
| `s0_normal` | Ort. Hız (ClickHouse, m/sn) | `11.59 ± 0.07` | `11.81 ± 0.12` | `+1.90%` |
| `s1_surge` | Ort. Bekleme Süresi (sn/araç) | `65.07 ± 7.51` | `52.40 ± 1.63` | `+19.47%` |
| `s1_surge` | Ort. Seyahat Süresi (sn/araç) | `156.99 ± 12.20` | `141.82 ± 2.25` | `+9.66%` |
| `s1_surge` | Ort. Zaman Kaybı — `timeLoss` (sn/araç) | `99.85 ± 11.13` | `85.35 ± 2.10` | `+14.52%` |
| `s1_surge` | Ort. Duruş Sayısı (duruş/araç) | `2.37 ± 0.26` | `2.09 ± 0.12` | `+11.76%` |
| `s1_surge` | Throughput (araç/saat) | `4016.12 ± 85.11` | `3964.10 ± 72.81` | `-1.30%` |
| `s1_surge` | Ort. Kuyruk Uzunluğu (XML, m) | `555.09 ± 51.09` | `451.94 ± 14.20` | `+18.58%` |
| `s1_surge` | Maks. Kuyruk Uzunluğu (XML, m) | `1987.46 ± 32.55` | `1659.33 ± 22.21` | `+16.51%` |
| `s1_surge` | Ort. / Maks. Kuyruk (ClickHouse, araç) | `1.03 ± 0.03` / `12.67 ± 1.15` | `0.99 ± 0.05` / `12.67 ± 1.15` | `+4.31%` / `0.00%` |
| `s1_surge` | Ort. Hız (ClickHouse, m/sn) | `10.87 ± 0.03` | `11.24 ± 0.13` | `+3.38%` |
| `s2_closure` | Ort. Bekleme Süresi (sn/araç) | `41.98 ± 3.50` | `46.04 ± 2.36` | `-9.68%` |
| `s2_closure` | Ort. Seyahat Süresi (sn/araç) | `114.77 ± 4.40` | `119.71 ± 3.13` | `-4.31%` |
| `s2_closure` | Ort. Zaman Kaybı — `timeLoss` (sn/araç) | `67.22 ± 4.36` | `72.33 ± 2.35` | `-7.60%` |
| `s2_closure` | Ort. Duruş Sayısı (duruş/araç) | `1.80 ± 0.14` | `1.84 ± 0.03` | `-2.20%` |
| `s2_closure` | Throughput (araç/saat) | `3980.44 ± 57.95` | `4055.46 ± 88.66` | `+1.88%` |
| `s2_closure` | Ort. Kuyruk Uzunluğu (XML, m) | `366.78 ± 24.09` | `421.28 ± 5.95` | `-14.86%` |
| `s2_closure` | Maks. Kuyruk Uzunluğu (XML, m) | `994.00 ± 158.60` | `994.82 ± 70.36` | `-0.08%` |
| `s2_closure` | Ort. / Maks. Kuyruk (ClickHouse, araç) | `1.12 ± 0.04` / `14.67 ± 0.58` | `1.09 ± 0.07` / `14.67 ± 0.58` | `+3.51%` / `0.00%` |
| `s2_closure` | Ort. Hız (ClickHouse, m/sn) | `11.20 ± 0.05` | `11.27 ± 0.18` | `+0.61%` |

**Araç Tamamlanma, Ağa Giremeyen Araç ve Teleport Özeti (`summary_vehicles_teleports.csv`, 3 Seed Ort. ± Std):**

| Senaryo | Mod | Yüklenen (`loaded`) | Ağa Giremeyen (`not_entered`) | Biten Araç (`arrived`) | Teleport |
|---|---|---|---|---|---|
| `s0_normal` | `fixed` | `3524.0 ± 53.2` | `26.7 ± 17.0` | `3414.3 ± 47.6` | `0.0 ± 0.0` |
| `s0_normal` | `adaptive` | `3524.0 ± 53.2` | `76.0 ± 30.5` | `3369.3 ± 47.7` | `0.0 ± 0.0` |
| `s1_surge` | `fixed` | `4125.0 ± 89.5` | `39.7 ± 12.7` | `4015.0 ± 85.1` | `4.3 ± 2.3` |
| `s1_surge` | `adaptive` | `4125.0 ± 89.5` | `91.7 ± 11.6` | `3963.0 ± 72.8` | `10.3 ± 2.3` |
| `s2_closure` | `fixed` | `4538.0 ± 106.5` | `413.7 ± 69.0` | `3979.3 ± 57.9` | `0.7 ± 1.2` |
| `s2_closure` | `adaptive` | `4538.0 ± 106.5` | `337.0 ± 162.9` | `4054.3 ± 88.6` | `0.0 ± 0.0` |

### 7.2 Sistem Performansı ve Gecikme Dağılımı

9 adaptif koşuda toplam **57 uygulanan sinyal değişikliği** kaydedilmiştir (`s0_normal`: 15, `s1_surge`: 25, `s2_closure`: 17). Tüm 57 uygulanan karar üzerinden **uçtan uca gecikme** ortalama **`2.63 sn`**, medyan (p50) **`2.61 sn`**, p95 **`3.21 sn`** ölçülmüştür.

**Senaryo Bazında Ara Adım Gecikme Kırılımı (`system_metrics.csv`, adaptif 3 seed ortalaması, saniye):**

| Senaryo | Uygulanan Karar (Ort. / Toplam) | Spark (`t1 - t0`) Ort / p50 / p95 | Karar (`t2 - t1`) Ort / p50 / p95 | Uygulama (`t3 - t2`) Ort / p50 / p95 | Uçtan Uca (`t3 - t0`) Ort / p50 / p95 |
|---|---|---|---|---|---|
| `s0_normal` | `5.0 ± 2.0` (15) | `2.30 / 2.19 / 2.58` | `0.12 / 0.12 / 0.15` | `0.11 / 0.04 / 0.34` | `2.53 / 2.48 / 2.97` |
| `s1_surge` | `8.3 ± 1.2` (25) | `2.45 / 2.53 / 2.77` | `0.12 / 0.13 / 0.15` | `0.12 / 0.09 / 0.29` | `2.70 / 2.74 / 3.13` |
| `s2_closure` | `5.7 ± 0.6` (17) | `2.37 / 2.42 / 2.56` | `0.11 / 0.11 / 0.14` | `0.15 / 0.06 / 0.46` | `2.63 / 2.58 / 3.06` |

**Akış Sağlığı ve Süreklilik Özeti (`system_metrics_rps_sql.csv` ve `runs_metrics.csv`, 18 koşu):**

| Sistem Metriği | Ölçülen Değer | Açıklama |
|---|---|---|
| Toplam Ham Kayıt / Koşu (`traffic.raw`) | `68.400` (18/18 koşuda) | `19 şerit × 3600 sim-sn = 68.400` beklenen kayıt; **%100 akış sürekliliği** |
| Akış Hızı (Kayıt/saniye) | Ort. `94.70` (`94.48–94.74`), p50 `95`, p95 `95` kayıt/sn | `19 şerit × SIM_SPEED (5) = 95 kayıt/sn` teorik hızla örtüşüyor |
| Boşluk Olan Saniye (`raw_gap_seconds`) | 17 koşuda `0`, 1 koşuda `1` sn (`s1_surge_fixed_seed6`) | Kayıt kaybı olmadan anlık 1 sn duvar saati gecikmesi |

### 7.3 Karşılaştırma Grafikleri

![Senaryo Bazında Genel Performans Özeti](figures/bar_overview.png)

*Şekil 5 — Senaryo bazında sabit zamanlı ve adaptif kontrolün temel trafik metrikleri karşılaştırması (`docs/figures/bar_overview.png`).*

![Senaryo Bazında Ortalama Bekleme Süresi](figures/bar_waiting_time.png)

*Şekil 6 — Senaryo bazında ortalama bekleme süresi karşılaştırması, 3 seed ortalaması ± standart sapma (`docs/figures/bar_waiting_time.png`).*

![Zaman Serisi Kuyruk Uzunluğu](figures/queue_timeseries.png)

*Şekil 7 — Senaryolar boyunca sabit zamanlı ve adaptif kontrolün zaman serisi kuyruk uzunluğu karşılaştırması (`docs/figures/queue_timeseries.png`).*

![Uçtan Uca Sistem Gecikmesi](figures/system_latency.png)

*Şekil 8 — Senaryo bazında uçtan uca sistem gecikmesi: ortalama, medyan (p50) ve p95 (`docs/figures/system_latency.png`). Sabit modda karar uygulanmadığı için bu gecikme ölçülmez; ara adım kırılımı Bölüm 7.2'deki tabloda verilmiştir.*

---

## 8. Tartışma ve Karşılaşılan Teknik Sorunlar

### 8.1 Deneysel Bulguların Yorumlanması
18 resmi koşunun sonuçları tek yönlü bir üstünlükten ziyade **senaryoya bağlı karışık (trade-off içeren)** bir tablo ortaya koymaktadır:

- **Ani yoğunluk (`s1_surge`):** Adaptif kontrol, ana koridordaki 900–1800 sn talep sıçramasında tamamlanan araçların ortalama bekleme süresini **%19.47** (`65.07 → 52.40 sn`), seyahat süresini **%9.66** (`156.99 → 141.82 sn`), zaman kaybını **%14.52** ve ortalama XML kuyruğunu **%18.58** azaltmıştır. Ancak bu kazanımın yanında ağa giremeyen araç ortalaması **`39.7`'den `91.7`'ye** çıkmış, tamamlanan araç sayısı **%1.3** (`4015.0 → 3963.0`) azalmış ve teleport sayısı **`4.3`'ten `10.3`'e** yükselmiştir. `tripinfo.xml` üzerinden hesaplanan ortalama bekleme süresi yalnızca yolculuğunu tamamlayan (`arrived`) araçları kapsadığından, `s1_surge`'deki iyileşmenin bir kısmı ana bulvara verilen öncelik (`ew_prio`) nedeniyle yan yoldan ağa giremeyen araçların ortalamaya dâhil olmamasından kaynaklanıyor olabilir.
- **Normal trafik (`s0_normal`):** Adaptif kontrol sabit zamanlıya göre hafifçe daha kötü performans göstermiştir: ortalama bekleme **%3.16** artmış (`18.63 → 19.22 sn`), biten araç sayısı `3414.3`'ten `3369.3`'e gerilemiş ve ağa giremeyen araç sayısı ortalama `+49.3` artmıştır (`26.7 → 76.0`). Bu durum, **Araştırma Sorusu 1'e doğrudan ve dürüst bir yanıttır:** normal trafikte `J2` ve `J3` kavşakları gereksiz yere `ew_prio` planına geçmiş (3 seed toplamında **15 uygulanan karar**), bunun sonucunda dengeli akışta yan yollar aleyhine küçük bir bozulma oluşmuştur.
- **Bozulma / şerit kapanması (`s2_closure`):** Adaptif kontrolün tamamlanan araç bazında bekleme süresi **%9.68** (`41.98 → 46.04 sn`) ve ortalama XML kuyruğu **%14.86** (`366.78 → 421.28 m`) daha kötü görünmektedir. Buna karşılık adaptif mod, tamamlanan araç sayısını **%1.88 (+75.0 araç; `3979.3 → 4054.3`)** artırmış, ağa giremeyen araç sayısını **`413.7`'den `337.0`'ye** düşürmüş ve teleport sayısını **`0.0`** düzeyinde tutmuştur (`fixed`: `0.7`). Daha fazla aracın ağa girip yolculuğunu tamamlayabilmesi, yoğunluk altındaki bu ek araçların bekleme ortalamasını yukarı çekmesine yol açmış olabilir; ancak bu nedensellik eldeki toplu metriklerle kesin olarak kanıtlanmış değil, verilerle tutarlı olası bir açıklamadır.
- **Sistem performansı ve darboğaz:** Toplam 57 uygulanan kararda uçtan uca gecikmenin ortalama **`2.63 sn`** (medyan `2.61 sn`, p95 `3.21 sn`) ve akış sürekliliğinin 18 koşuda **%100** (`68.400 / 68.400` kayıt, ~`94.7 kayıt/sn`) olması, akış mimarisinin gerçek zamanlı sinyal kontrolü için kararlı biçimde çalıştığını göstermektedir. Gecikme kırılımında karar servisi (`~0.12 sn`) ve bridge uygulaması (`~0.13 sn`) ihmal edilebilir düzeydeyken, gecikmenin yaklaşık **%90'ı** (`~2.38 sn`) Spark pencere kapanışı + watermark aşamasından kaynaklanmaktadır.

### 8.2 Spark Pencere, Watermark ve Trigger Parametrelerinin Gecikmeye Etkisi
Spark Structured Streaming `append` modunda bir $[t, t + W)$ penceresini ancak küresel watermark pencere bitişini aştığında ($\max(\text{event\_time}) - D_{\text{watermark}} > t + W$) yayınlar. Dolayısıyla penceredeki son kaydın üretilmesinden (`window_last_ts`) pencerenin Kafka'ya yazılmasına (`emitted_at`) kadar geçen Spark gecikmesi teorik olarak şu bileşenlerden oluşur:

$$\Delta t_{\text{spark}} \approx \frac{D_{\text{watermark}}}{\text{SIM\_SPEED}} + [0, T_{\text{trigger}}] + t_{\text{exec}}$$

Varsayılan ayarlarla (`WINDOW_SEC = 10` sim-sn, `WATERMARK_SEC = 2` sim-sn, `TRIGGER_SEC = 1` gerçek sn, `SIM_SPEED = 5`), watermark beklemesi gerçek saatte ~`0.4 sn`, trigger aralığı `0–1.0 sn` katkı yapar; buna mikro-batch yürütme süresi ($t_{\text{exec}}$) eklenir. Deneysel ölçümlerde Spark aşaması ortalama **`2.30–2.45 sn`** (p50 `2.19–2.53 sn`, p95 `2.56–2.77 sn`) ile toplam **`2.63 sn`** uçtan uca gecikmenin yaklaşık %90'ını oluşturmuş; buna karşılık karar (`0.11–0.12 sn`) ve TraCI uygulama (`0.11–0.15 sn`) aşamaları çok düşük kalmıştır. Bu sonuç, sistemdeki ana gecikme darboğazının Spark pencere/watermark ve mikro-batch yürütme katmanında olduğunu, ancak ~2.6 sn'lik tepki süresinin 66–68 sn'lik sinyal çevrimi ve `min_hold_sec = 120` sim-sn kontrol aralığı yanında pratik açıdan yeterli olduğunu göstermektedir.

### 8.3 Geliştirme Sürecinde Karşılaşılan Gerçek Teknik Sorunlar ve Çözümler
Projenin entegrasyon ve kalibrasyon aşamalarında aşağıdaki somut teknik sorunlarla karşılaşılmış ve kalıcı çözümler uygulanmıştır:

1. **Ortam değişkenlerinin `config.yaml` eşiklerini ezmesi:** `DecisionConfig` yükleme sırası `ENV > config.yaml > varsayılan` olarak tasarlandığı için, `.env` dosyasında eski yüksek eşikler (`Q_HIGH=20` vb.) tanımlı kaldığında `networks/izmit/config.yaml` içindeki kalibre edilmiş değerler (`q_high=7.0`) devre dışı kalmıştır. Bu nedenle eski eşiklerle yürütülen bazı uyarlamalı koşularda hiç karar çıkmamış, bazılarında ise sınırlı sayıda karar üretilmiştir (bir pilotta 7 karar); karar üretimi yalnızca bekleme eşiğinin ardışık pencerelere denk gelmesine bağlı kalmıştır. **Çözüm:** `.env.example` içinde eşik değişkenleri yorum satırına alınmış, `docker-compose.yml` geçişi yalnızca tanımlı olduğunda geçersiz kılacak şekilde boş bırakılmış ve varsayılan kaynağın `config.yaml` olması sağlanmıştır.
2. **Kısa pencerenin kırmızı fazı kovalayıp planı sürekli değiştirmesi (phase-chasing / flapping):** 10 sn'lik tek pencere, 30 sn'lik kırmızı fazın sonuna denk geldiğinde dengeli trafikte bile yüksek kuyruk raporlayarak karar motorunun sürekli `ns_prio` ↔ `ew_prio` arasında salınmasına neden olmuştur. **Çözüm:** `decision.py` içine yaklaşık bir tam sinyal çevrimine karşılık gelen 60 sn'lik kayan ortalama (`smoothing_windows = 6`), şerit sayısıyla ağırlıklandırılmış kuyruk hesabı, `normal` plandan çıkışta yön baskınlık oranı (`direction_ratio = 1.3`), öncelik planları arası doğrudan geçiş koruması (`flip_q_high = 12.0`, `flip_ratio = 1.8`) ve `min_hold_sec = 120` sim-sn kilidi eklenmiştir.
3. **ISO-8601 metin / `Int64` uyuşmazlığıyla ClickHouse metriklerinin kaybolması:** Spark'ın `window_start` ve `window_end` alanlarını ISO-8601 metin formatında yazması, ClickHouse `traffic.metrics_kafka` tablosunun ise `Int64` (epoch milisaniye) beklemesi nedeniyle `kafka_skip_broken_messages` ayarı kayıtları sessizce düşürmüş ve `traffic.metrics` tablosu boş kalmıştır. **Çözüm:** `services/spark_job/metrics_job.py` içinde `unix_millis(window.start)` ve `unix_millis(window.end)` ile standart epoch milisaniye (`Int64`) çıktısına geçilmiş, ClickHouse Materialized View içinde `fromUnixTimestamp64Milli(...)` dönüşümü ile uçtan uca tip uyumu sağlanmıştır.
4. **SUMO Docker imajında eksik paylaşımlı kütüphaneler:** `python:3.11-slim-bookworm` tabanlı `sumo-bridge` imajında `eclipse-sumo` wheel paketiyle gelen `sumo` ikilisi headless çalışmasına rağmen `libgomp1`, `libxml2`, `libatomic1` ve X11/OpenGL paylaşımlı kütüphanelerine (`libx11-6`, `libgl1`, `libglu1-mesa` vb.) dinamik olarak bağlı olduğu için konteyner başlatılamamıştır. **Çözüm:** `services/sumo_bridge/Dockerfile` dosyasına ilgili minimum çalışma zamanı kütüphaneleri eklenerek imajın sorunsuz derlenip çalışması sağlanmıştır.

### 8.4 Sınırlılıklar ve Gelecek Çalışmalar
- **Tek senaryoda kalibre edilen eşikler:** Karar eşikleri yalnızca `s1_surge` senaryosunda seed 1–2 üzerinde ayarlanmış, `s0_normal` ve `s2_closure` için ayrı bir kalibrasyon yapılmamıştır. Bu nedenle normal trafikte gereksiz `ew_prio` geçişleri gözlenmiştir.
- **Küçük örneklem (3 seed) ve istatistiksel anlamlılık:** Her senaryo-mod çifti 3 seed (`4`, `5`, `6`) ile koşturulmuştur. Özellikle throughput, ortalama hız ve `s2_closure` ağa giremeyen araç sayısı gibi standart sapmaların örtüştüğü metriklerde gözlenen farklar istatistiksel olarak anlamlı olmayabilir; daha kesin çıkarım için daha fazla seed ile tekrarlama gerekir.
- **Sentetik talep:** Trafik akışları gerçek belediye/sensör verisi yerine olasılıksal SUMO `<flow>` tanımlarıyla üretilmiştir; gerçek saha döngü dedektörü veya kamera sayımlarıyla beslenmesi bir sonraki adım olabilir.
- **Bağımsız kavşak kontrolü:** `J1`, `J2` ve `J3` kendi yerel kuyruklarına göre bağımsız karar vermektedir. Koridor boyunca yeşil dalga (ofset koordinasyonu) veya komşu kavşak kuyruk bilgisini paylaşan koordineli kurallar eklenebilir.
- **Ölçeklenme sınırı:** Mevcut kurulum tek broker KRaft Kafka ve `local[2]` Spark moduyla bir geliştirme bilgisayarına (6–8 GB RAM) sığacak biçimde optimize edilmiştir; şehir ölçeğinde çoklu broker Kafka kümesi ve dağıtık Spark kümesi gerekecektir.
- **Gelecek iyileştirmeler:** Öncelik planı aktifken kesişen yan yolun aç kalmasını (starvation / ağa girememe ve teleport artışı) önleyen bir azami yan yol bekleme koruması eklenmesi ve normal trafikte gereksiz plan değişimini engellemek için daha yüksek giriş eşiği (`q_high`) veya kavşak bazlı eşik ayrımı uygulanması önerilmektedir.

---

## 9. Kaynaklar ve Kullanılan Araçlar

Bu projede kullanılan harita/veri kaynakları, açık kaynak yazılımlar ve Python kütüphaneleri aşağıda listelenmiştir:

| Bileşen / Kaynak | Sürüm / Referans | Lisans | Kullanım Amacı |
|---|---|---|---|
| **OpenStreetMap (OSM)** | © OpenStreetMap katkıcıları (`networks/izmit/map.osm`) | ODbL 1.0 | İzmit Gazi Mustafa Kemal Blv. gerçek yol ağı ve kavşak topolojisi |
| **Eclipse SUMO** | `eclipse-sumo 1.29.0`, `traci 1.29.0`, `sumolib 1.29.0` — Lopez, P. A., Behrisch, M., Bieker-Walz, L., Erdmann, J., Flötteröd, Y. P., Hilbrich, R., Lücken, L., Rummel, J., Wagner, P., & Wießner, E. (2018). *Microscopic Traffic Simulation using SUMO*. IEEE ITSC. | EPL-2.0 / GPL-2.0+ | Mikroskobik trafik simülasyonu, `netconvert`, TraCI arayüzü |
| **Apache Kafka** | `apache/kafka:3.8.0` (KRaft modu) | Apache-2.0 | Dağıtık olay akışı aracısı |
| **Apache Spark** | `apache/spark:3.5.1-python3` + `org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.1` | Apache-2.0 | Structured Streaming ile pencere bazlı trafik metriği hesabı |
| **ClickHouse** | `clickhouse/clickhouse-server:24.8` | Apache-2.0 | Zaman serisi ve analitik depolama (`raw`, `metrics`, `decisions`) |
| **Grafana** | `grafana/grafana:11.2.0` + `grafana-clickhouse-datasource` | AGPL-3.0 / Apache-2.0 | Canlı izleme panoları |
| **Docker & Docker Compose** | Docker Compose v2 | Apache-2.0 | Servis orkestrasyonu ve tekrarlanabilir ortam |
| **Python ve Kütüphaneleri** | Python `3.11`, `confluent-kafka 2.5.3` (Apache-2.0), `PyYAML 6.0.2` (MIT), `python-dotenv 1.0.1` (BSD-3-Clause), `pandas >= 2.0` (BSD-3-Clause), `matplotlib >= 3.7` (PSF-based), `numpy` (BSD-3-Clause) | İlgili açık kaynak lisansları | Servis geliştirme, yapılandırma, veri analizi ve grafik üretimi |

### 9.1 Yapay Zekâ Araçlarının Kullanımı
Projenin kod geliştirme, yapılandırma dosyalarının hazırlanması ve rapor taslağının oluşturulması süreçlerinde yapay zekâ ajanlarından yararlanılmıştır.

- **Ekip içi sorumluluk paylaşımı:** Hamza Akdemir; yol ağı ve senaryolar, SUMO köprüsü, karar servisi, Docker Compose altyapısı, deney betikleri ve README. Eren Özdemir; Spark akış işleme, ClickHouse şeması, Grafana panosu, sonuç analizi ve final raporu.
- **Doğrulama kapsamı:** Sistem, 3 senaryo × 2 kontrol modu × 3 seed olmak üzere 18 tam koşu ile denenmiş; SUMO köprüsü, karar servisi ve Spark işi birim testleriyle kontrol edilmiştir.
- **Beyan notu:** Proje şartnamesinde yapay zekâ kullanımına ilişkin ayrı bir kural yer almamaktadır. Yapay zekâ araçları yukarıda belirtilen süreçlerde yardımcı olarak kullanılmıştır.
