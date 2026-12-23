# Gerçek Zamanlı Büyük Veri Tabanlı Adaptif Trafik Sinyal Kontrol Sistemi

Gerçek bir şehir içi koridordan (OpenStreetMap) türetilen, birbirine bağlı en az 3 sinyalize kavşak içeren SUMO trafik ağı üzerinde **SUMO → Kafka → Spark Structured Streaming → Karar Servisi → SUMO** kapalı döngüsünü çalıştıran, sabit zamanlı kontrol ile kural tabanlı (eşik + ardışık pencere + hysteresis + minimum bekleme süresi) adaptif kontrolü karşılaştıran ve sistem/trafik metriklerini ClickHouse + Grafana üzerinde canlı izleyen büyük veri akış sistemi.

> **Tasarım İlkesi:** Karar mantığı Spark içinde değil, ayrı bir `decision` servisinde çalışır; makine öğrenmesi / pekiştirmeli öğrenme (ML/RL) kullanılmaz. TraCI bağlantısını yalnızca `sumo-bridge` tutar.

---

## Mimari Genel Bakış

![Sistem Mimarisi](docs/architecture.png)

```mermaid
flowchart LR
    SUMO["SUMO Simülasyonu<br/>OSM Ağı · J1, J2, J3"]
    BRIDGE["sumo-bridge<br/>Python 3.11 + TraCI"]
    K_RAW[("Kafka<br/>traffic.raw")]
    SPARK["Spark Structured Streaming<br/>10 sn Pencere · 2 sn Watermark"]
    K_MET[("Kafka<br/>traffic.metrics")]
    DEC["decision-service<br/>Eşik · N_CONSEC · Hysteresis · MIN_HOLD"]
    K_CTRL[("Kafka<br/>traffic.control")]
    K_EVT[("Kafka<br/>traffic.events")]
    CH[("ClickHouse<br/>traffic: raw, metrics, decisions")]
    GRAF["Grafana<br/>Canlı Dashboard"]

    SUMO -- "Şerit metrikleri (1 sim-sn)" --> BRIDGE
    BRIDGE -- "key = tls_id" --> K_RAW
    K_RAW --> SPARK
    SPARK -- "Pencere göstergeleri" --> K_MET
    K_MET --> DEC
    DEC -- "Plan değişikliği (adaptive)" --> K_CTRL
    K_CTRL -- "setProgram()" --> BRIDGE
    BRIDGE -- "Uygulama onayı" --> K_EVT
    DEC -. "Uygulanmadı kaydı (fixed)" .-> K_EVT
    BRIDGE -- "Sinyal planı" --> SUMO

    K_RAW -. "Kafka Engine + MV" .-> CH
    K_MET -. "Kafka Engine + MV" .-> CH
    K_EVT -. "Kafka Engine + MV" .-> CH
    CH --> GRAF
```

Kaynak diyagram dosyaları: [`docs/architecture.mmd`](docs/architecture.mmd) ve [`docs/architecture.png`](docs/architecture.png).

### Kafka Topic'leri ve Veri Akışı

| Topic | Üretici | Tüketici | İçerik Özeti (`key = tls_id`) |
|---|---|---|---|
| `traffic.raw` | `sumo-bridge` | `spark-job`, ClickHouse | Her simülasyon saniyesinde şerit bazlı `halting`, `speed`, `occupancy`, `waiting`, `veh`, `event_time`, `ts_wall` |
| `traffic.metrics` | `spark-job` | `decision`, ClickHouse | Pencere × kavşak × yaklaşım (`N/S/E/W`) bazlı `queue_avg`, `queue_max`, `wait_avg`, `speed_avg`, `occ_avg`, `veh_avg`, `n_records`, `last_ts_wall`, `emitted_at` |
| `traffic.control` | `decision` | `sumo-bridge` | Hedef sinyal planı (`normal`, `ns_prio`, `ew_prio`), yoğunluk seviyesi, gerekçe ve zaman damgaları |
| `traffic.events` | `sumo-bridge` (ve `fixed` modda `decision`) | ClickHouse | Uygulanan (veya `fixed` modda uygulanmayan) kararların `window_last_ts`, `emitted_at`, `decided_at`, `applied_at` kayıtları |

---

## Gereksinimler

- **Docker** (Docker Engine 24+ veya Docker Desktop) ve **Docker Compose v2** (`docker compose`)
- **RAM:** Docker için **en az 6–8 GB RAM** ayrılması önerilir (tek broker KRaft Kafka, local mode Spark, ClickHouse bellek limiti ile).
- **Disk:** İmajlar ve deney çıktıları için en az 10 GB boş alan.
- **Opsiyonel (yerel analiz ve yeni harita düzenleme için):**
  - Python 3.11 (`pandas`, `matplotlib`, `PyYAML`)
  - Eclipse SUMO (`netconvert`, `sumo-gui`, `netedit`)

---

## Hızlı Başlangıç (Çalıştırma)

### Linux / macOS (Bash)

```bash
cp .env.example .env
docker compose up -d
```

### Windows (PowerShell)

```powershell
Copy-Item .env.example .env
docker compose up -d
```

Servislerin durumunu ve loglarını kontrol etmek için:

```bash
docker compose ps
docker compose logs -f sumo-bridge spark decision
```

Sistemi durdurmak için:

```bash
docker compose down
# Veritabanı ve Kafka hacimlerini (volume) de sıfırlamak için:
docker compose down -v
```

---

## Grafana Canlı İzleme

Sistem ayağa kalktığında Grafana otomatik olarak ClickHouse veri kaynağı ve proje panoları (`grafana/provisioning/`) ile hazır açılır; elle kurulum gerekmez.

- **Adres:** `http://localhost:3000`
- **Kullanıcı adı:** `admin` *(varsayılan; `.env` içinde özelleştirilebilir)*
- **Şifre:** `admin` *(varsayılan; `.env` içinde özelleştirilebilir)*

Dashboard panelleri:
1. Kavşakların (`J1`, `J2`, `J3`) anlık yoğunluk durumu (seviye rengiyle)
2. Her kavşakta seçili sinyal planı (`normal` / `ns_prio` / `ew_prio`)
3. Kuyruk uzunluğu zaman serisi
4. Bekleme süresi zaman serisi
5. Kontrol değişiklikleri zaman çizelgesi
6. Son kontrol kararları tablosu
7. Uçtan uca gecikme (`applied_at - window_last_ts`) ve ara adımlar
8. Kayıt/saniye (sistem sağlığı)
9. Uçtan uca gecikme dağılımı (ortalama / p50 / p95)

---

## Senaryo, Mod ve Seed Değiştirme

Tüm çalışma parametreleri `.env` dosyası üzerinden yönetilir (koda sabitlenmez):

| Değişken | Varsayılan / Değerler | Açıklama |
|---|---|---|
| `NETWORK_DIR` | `networks/izmit` | Kullanılacak SUMO ağ klasörü (göreli yol) |
| `SCENARIO` | `s0_normal` \| `s1_surge` \| `s2_closure` | Trafik senaryosu |
| `CONTROL_MODE` | `fixed` \| `adaptive` | Sabit zamanlı veya adaptif kontrol |
| `SEED` | `1` (veya `2`, `3`, …) | SUMO tekrarlanabilirlik tohumu |
| `RUN_ID` | *(boşsa `${SCENARIO}_${CONTROL_MODE}_seed${SEED}`)* | Koşu kimliği |
| `SIM_SPEED` | `5` | Simülasyon hız çarpanı (`1 sim-sn = 1/SIM_SPEED gerçek sn`) |
| `SIM_END` | `3600` | Simülasyon süresi (sim-saniye) |
| `WINDOW_SEC` / `WATERMARK_SEC` / `TRIGGER_SEC` | `10` / `2` / `1` | Spark pencere, watermark ve trigger süreleri (sn) |
| `Q_HIGH` / `Q_HIGH_EXIT` / `N_CONSEC` / `MIN_HOLD_SEC` | `7.0` / `4.0` / `2` / `120` *(kaynak: `config.yaml`)* | Karar servisi eşik, hysteresis, ardışık pencere ve min. bekleme (kaynak `networks/izmit/config.yaml`, ortam değişkeni ayarlanırsa ezer) |

### Tek Bir Koşuyu Özelleştirerek Çalıştırma

Karar servisi modu ve koşu kimliğini yalnızca kendi açılışında okur; bu yüzden her koşudan önce `spark` ve `decision` yeniden başlatılır. Simülasyonu başlatmadan önce `docker compose logs spark decision` ile iki servisin hazır olduğunu kontrol edin.

**Linux / macOS (Bash):**
```bash
export SCENARIO=s1_surge CONTROL_MODE=adaptive SEED=2 RUN_ID=s1_surge_adaptive_seed2
CLEAN_CHECKPOINT_ON_START=true docker compose up -d --force-recreate --no-deps spark decision
docker compose run --rm sumo-bridge
unset SCENARIO CONTROL_MODE SEED RUN_ID
```

**Windows (PowerShell):**
```powershell
$env:SCENARIO="s1_surge"; $env:CONTROL_MODE="adaptive"; $env:SEED="2"; $env:RUN_ID="s1_surge_adaptive_seed2"
$env:CLEAN_CHECKPOINT_ON_START="true"
docker compose up -d --force-recreate --no-deps spark decision
docker compose run --rm sumo-bridge
Remove-Item Env:SCENARIO, Env:CONTROL_MODE, Env:SEED, Env:RUN_ID, Env:CLEAN_CHECKPOINT_ON_START
```

### Görsel Simülasyon (`sumo-gui` ile Canlı İzleme — Windows)

Kafka, Spark, karar servisi, ClickHouse ve Grafana Docker'da çalışırken simülasyonu yerel `sumo-gui` penceresinde canlı izlemek için:

```powershell
.\experiments\run_gui.ps1
# Özel senaryo/mod/seed ile:
.\experiments\run_gui.ps1 -Scenario s2_closure -Mode adaptive -Seed 4
```

---

## Tüm Deneyleri Koşma ve Analiz

Deney matrisi **3 senaryo** (`s0_normal`, `s1_surge`, `s2_closure`) × **2 mod** (`fixed`, `adaptive`) × **3 seed** (`4`, `5`, `6`) = **18 koşu** içerir *(karar eşikleri seed 1 ve 2 ile ayarlandığı için resmi ölçümde görülmemiş seed 4, 5, 6 kullanılır)*. `SIM_SPEED=5` ve `SIM_END=3600` ayarlarıyla her koşu yaklaşık 12 dakika, tüm set yaklaşık 4 saat sürer.

### 1. Tüm Deneyleri Çalıştırma

Önce altyapı servislerinin (`kafka`, `spark`, `decision`, `clickhouse`, `grafana`) ayakta olduğundan emin olun, ardından deney betiğini çalıştırın:

**Linux / macOS (Bash):**
```bash
bash experiments/run_all.sh
```

**Windows (PowerShell):**
```powershell
.\experiments\run_all.ps1
```

Her koşu sonunda SUMO çıktıları (`tripinfo.xml`, `summary.xml`, `queue.xml`) `results/<RUN_ID>/` altına, akış ve gecikme kayıtları ise ClickHouse `traffic` veritabanına kaydedilir.

### 2. Karşılaştırmalı Analiz ve Grafik Üretimi

```bash
python analysis/compare.py --seeds 4,5,6 --output-dir analysis/output
```

Bu komut XML çıktıları ile ClickHouse tablolarını birleştirerek senaryo bazında 3 seed ortalaması ± standart sapma, yüzde iyileşme tabloları (CSV) ve karşılaştırma grafiklerini `analysis/output/` klasörüne üretir.

---

## Yeni Bir Ağ Ekleme

Sistem, ağa özel tüm dosyaları `networks/<ag-adi>/` klasöründe tutar; yeni bir şehir içi koridor eklemek için servis kodlarını değiştirmeniz gerekmez:

1. **Klasör oluşturun:** `networks/<yeni-ag>/` ve `networks/<yeni-ag>/scenarios/`.
2. **Haritayı indirin:** OpenStreetMap üzerinden birbirine yakın en az 3 sinyalize kavşak içeren küçük bir koridoru `networks/<yeni-ag>/map.osm` olarak dışa aktarın.
3. **SUMO ağına dönüştürün:**
   ```bash
   netconvert --osm-files networks/<yeni-ag>/map.osm \
     -o networks/<yeni-ag>/net.net.xml \
     --tls.guess-signals --tls.join \
     --junctions.join --geometry.remove \
     --remove-edges.isolated \
     --keep-edges.by-vclass passenger \
     --output.street-names
   ```
4. **Görsel kontrol ve ID sadeleştirme:** `sumo-gui` / `netedit` ile trafik ışıklarını doğrulayın ve kavşak ID'lerini (`J1`, `J2`, `J3`) sadeleştirin.
5. **Sinyal planlarını tanımlayın:** `networks/<yeni-ag>/tls_programs.add.xml` içine her kavşak için `normal` (30/30 sn), `ns_prio` (40/20 sn) ve `ew_prio` (20/40 sn) planlarını sarı fazları (3–4 sn) koruyarak ekleyin.
6. **Ağ konfigürasyonunu yazın:** `networks/izmit/config.yaml` dosyasını kopyalayıp yeni kavşak ID'leri, şerit → yaklaşım yönü (`N`, `S`, `E`, `W`) eşlemeleri ve eşik değerlerini güncelleyin.
7. **Senaryoları ekleyin:** `scenarios/` altına `s0_normal`, `s1_surge`, `s2_closure` rota (`.rou.xml`) ve `.sumocfg` dosyalarını yerleştirin (tüm akışlarda tekrarlanabilirlik için `probability` kullanın).
8. **Ağı etkinleştirin:** `.env` dosyasında `NETWORK_DIR=networks/<yeni-ag>` olarak güncelleyin ve `docker compose up -d` ile başlatın.

---

## Repo Yapısı

```text
adaptive-traffic/
├── docker-compose.yml
├── .env.example
├── README.md
├── networks/izmit/
│   ├── map.osm, net.net.xml
│   ├── tls_programs.add.xml
│   ├── config.yaml
│   ├── scenarios/ (s0_normal, s1_surge, s2_closure)
│   └── *.sumocfg
├── services/
│   ├── sumo_bridge/   (Dockerfile, bridge.py)
│   ├── spark_job/     (Dockerfile, metrics_job.py)
│   └── decision/      (Dockerfile, decision.py)
├── clickhouse/init.sql
├── grafana/provisioning/ (datasources/, dashboards/)
├── experiments/       (run_all.sh, run_all.ps1, run_gui.ps1)
├── analysis/          (compare.py, output/: özet tablolar ve grafikler)
├── results/           (koşuların ham SUMO çıktıları; repoya eklenmez)
└── docs/              (architecture.mmd, architecture.png, rapor.md, ...)
```

---

## Harita, Veri Kaynağı, Üçüncü Taraf Kütüphaneler ve Lisanslar

| Bileşen / Kaynak | Sürüm / Detay | Lisans | Kullanım Amacı |
|---|---|---|---|
| **OpenStreetMap (OSM)** | Seçilen gerçek şehir içi yol ağı (`map.osm`) | ODbL 1.0 (© OpenStreetMap katkıcıları) | Gerçek yol topolojisi ve kavşak geometrisi |
| **Sentetik Trafik Talebi** | SUMO `<flow probability="...">` (S0, S1, S2) | Proje içi sentetik veri | Tekrarlanabilir talep ve bozulma senaryoları |
| **Eclipse SUMO** | `sumo`, `netconvert`, `traci`, `sumolib` | EPL-2.0 / GPL-2.0+ | Mikroskobik trafik simülasyonu ve TraCI arayüzü |
| **Apache Kafka** | `apache/kafka:3.8.0` (KRaft modu) | Apache-2.0 | Dağıtık olay akışı (broker) |
| **Apache Spark** | `3.5.1` + `spark-sql-kafka-0-10_2.12:3.5.1` | Apache-2.0 | Structured Streaming ile pencere bazlı metrik hesabı |
| **ClickHouse** | `clickhouse/clickhouse-server:24.8` | Apache-2.0 | Zaman serisi / analitik depolama (`raw`, `metrics`, `decisions`) |
| **Grafana** | `grafana/grafana:11.2.0` | AGPL-3.0 | Canlı izleme panoları |
| **Grafana ClickHouse Datasource** | `grafana-clickhouse-datasource` | Apache-2.0 | Grafana ↔ ClickHouse bağlantısı |
| **Python** | `3.11` | PSF License | Servisler ve analiz betikleri |
| **confluent-kafka** | `2.5.3` | Apache-2.0 | Python Kafka üretici/tüketici istemcisi |
| **PyYAML** | 6.x | MIT | `config.yaml` ayrıştırma |
| **pandas & matplotlib** | Analiz ortamı | BSD-3-Clause / PSF-based | Deney sonuçlarının istatistiksel özeti ve grafikler |
