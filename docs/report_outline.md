# Final Rapor İskeleti — Gerçek Zamanlı Büyük Veri Tabanlı Adaptif Trafik Sinyal Kontrol Sistemi

> **Kullanım Notu:** Bu belge 9 zorunlu bölümden oluşan final rapor taslağıdır. Tüm deneysel ölçümler, konum koordinatları ve görsel referansları `[DOLDURULACAK]` yer tutucularıyla bırakılmıştır; deneyler tamamlandıktan sonra `analysis/compare.py` ve ClickHouse çıktılarıyla doldurulacaktır. **Sayı uydurulmaz.**

---

## 1. Giriş ve Problem Tanımı

**Bu bölümde yazılacak noktalar:**
- Şehir içi trafikte sabit zamanlı (fixed-time) sinyal kontrolünün temel sınırlılıkları: gün içi talep dalgalanmalarına, ani yoğunluklara ve şerit kapanması/kaza gibi bozulmalara tepki verememesi.
- Projenin amacı: gerçek bir şehir içi koridordan alınan en az 3 bağlantılı sinyalize kavşakta, akan trafik verisini gerçek zamanlı işleyerek kural tabanlı adaptif sinyal kontrolü uygulamak ve sabit zamanlı kontrol ile adil koşullarda karşılaştırmak.
- Sistemin kapsamı: `SUMO → Kafka → Spark Structured Streaming → Karar Servisi → SUMO` kapalı döngüsü, ClickHouse üzerinde kalıcı kayıt ve Grafana ile canlı izleme.
- Bilinçli tasarım sınırı: makine öğrenmesi / pekiştirmeli öğrenme (ML/RL) kullanılmaması; açıklanabilir, deterministik eşik + ardışık pencere + hysteresis + minimum bekleme süresi yaklaşımının tercih edilmesi.

**Taslak Metin / Yer Tutucular:**
- Problem özeti: `[DOLDURULACAK: 1–2 paragraf]`
- Araştırma soruları / hipotezler:
  1. Dengeli normal trafikte (`s0_normal`) adaptif kontrol ile sabit zamanlı kontrol arasındaki fark nedir?
  2. Ani talep artışında (`s1_surge`) ve bozulma/şerit kapanmasında (`s2_closure`) adaptif kontrol bekleme süresi, kuyruk uzunluğu ve throughput üzerinde ne kadar iyileşme sağlar?
  3. Akış işleme boru hattının uçtan uca gecikmesi gerçek zamanlı kontrol için yeterli midir?

---

## 2. Seçilen Gerçek Konum

**Bu bölümde yazılacak noktalar:**
- Seçilen şehir / koridor adı ve coğrafi sınır koordinatları (bounding box: min/max enlem-boylam).
- Birbirine bağlı en az 3 sinyalize kavşağın (`J1`, `J2`, `J3`) neden seçildiği: aynı ana aks üzerinde art arda olmaları, bir kavşaktaki kuyruğun diğerini etkilemesi, şerit yapısı ve yön dağılımı.
- Harita görüntüsü (OpenStreetMap ve `sumo-gui` ekran görüntüsü yan yana) ve kavşaklar arası mesafeler.

**Yer Tutucular:**
- Koridor adı ve konumu: `[DOLDURULACAK — örn. İzmit merkez ana aks]`
- Bounding Box koordinatları: `[DOLDURULACAK: min_lat, min_lon, max_lat, max_lon]`
- Kavşak özeti tablosu:

| Kavşak ID | Gerçek Kavşak / Cadde Adı | Koordinat (Enlem, Boylam) | Yaklaşım Yönleri | Bir Sonraki Kavşağa Mesafe (m) |
|---|---|---|---|---|
| `J1` | `[DOLDURULACAK]` | `[DOLDURULACAK]` | `N, S, E, W` | `[DOLDURULACAK]` |
| `J2` | `[DOLDURULACAK]` | `[DOLDURULACAK]` | `N, S, E, W` | `[DOLDURULACAK]` |
| `J3` | `[DOLDURULACAK]` | `[DOLDURULACAK]` | `N, S, E, W` | — |

- Görseller: `[DOLDURULACAK: Şekil 1 — OSM harita seçimi ve SUMO ağ görünümü]`

---

## 3. Veri ve Senaryo Hazırlama

**Bu bölümde yazılacak noktalar:**
- OpenStreetMap (`.osm`) verisinin indirilmesi ve `netconvert` parametreleri (`--tls.guess-signals`, `--tls.join`, `--junctions.join`, `--geometry.remove`, `--remove-edges.isolated`, `--keep-edges.by-vclass passenger`, `--output.street-names`).
- `netedit` / `sumo-gui` ile yapılan manuel düzeltmeler (gereksiz kenarların temizlenmesi, kavşak birleştirme, `J1/J2/J3` ID sadeleştirmesi).
- Önceden tanımlı sinyal planları (`tls_programs.add.xml`):
  - `normal`: 30 sn / 30 sn (sabit zamanlı kontrol her zaman bu planda kalır)
  - `ns_prio`: 45 sn / 20 sn (Kuzey-Güney öncelikli)
  - `ew_prio`: 20 sn / 45 sn (Doğu-Batı öncelikli)
  - Sarı fazların (3–4 sn) güvenlik gerekçesiyle tüm planlarda korunması.
- Sentetik ama tekrarlanabilir trafik üretimi: `<flow ... probability="...">` kullanımı ve `--seed` parametresinin rolü.
- Üç senaryonun ayrıntılı tanımı:
  - **S0 (`s0_normal`):** 3600 sim-sn boyunca tüm yönlerde dengeli trafik akışı.
  - **S1 (`s1_surge`):** 900–1800. sim-saniyeler arasında baskın bir yönde akışın 2–3 katına çıkması.
  - **S2 (`s2_closure`):** Yan yoldan yüksek katılım veya bir şeridin kapanması (özellikle `J2` üzerinde kuyruk birikmesi).

**Yer Tutucular:**
- Senaryo akış parametreleri tablosu (`probability`, başlangıç/bitiş saniyeleri, toplam beklenen araç sayısı): `[DOLDURULACAK]`
- `netedit` düzeltme notları: `[DOLDURULACAK]`

---

## 4. Yazılım Mimarisi

**Bu bölümde yazılacak noktalar:**
- Ekibin kendi çizdiği kapalı döngü mimari diyagramı (`docs/architecture.png` / `docs/architecture.mmd`).
- Kritik mimari kararlar:
  1. TraCI bağlantısının yalnızca `sumo-bridge` servisinde tutulması (çift bağlantı çakışmasını önler).
  2. Karar mantığının Spark içinde değil, bağımsız `decision` servisinde konumlandırılması.
  3. Tüm konfigürasyonun `.env` ve `networks/<ag>/config.yaml` üzerinden yönetilmesi (mutlak yol ve gömülü parametre yok).
  4. Tek `docker compose up -d` ile ayağa kalkabilirlik ve sabit konteyner sürümleri.
- Servislerin sorumlulukları (`sumo-bridge`, `kafka` KRaft, `spark-job`, `decision`, `clickhouse`, `grafana`).
- Kafka topic şemaları (`traffic.raw`, `traffic.metrics`, `traffic.control`, `traffic.events`, `key = tls_id`).
- Zaman modeli: `event_time = run_start + sim_time` (Spark pencereleri için) ve `ts_wall` (uçtan uca gecikme ölçümü için).
- ClickHouse şeması (`traffic.raw`, `traffic.metrics`, `traffic.decisions`) ve Kafka Engine + Materialized View entegrasyonu.
- Grafana provisioning yapısı ve 6 zorunlu panelin açıklaması.

**Yer Tutucular:**
- Şekil: `[DOLDURULACAK: Şekil 2 — Kapalı döngü sistem mimarisi (docs/architecture.png)]`
- Şekil: `[DOLDURULACAK: Şekil 3 — Grafana canlı dashboard görünümü]`

---

## 5. Threshold (Eşik) Mantığı

**Bu bölümde yazılacak noktalar:**
- Yaklaşım gruplaması: `ns = N + S`, `ew = E + W` ve baskın kuyruk metriği `q = max(queue_ns, queue_ew)`.
- Yoğunluk seviyeleri (örnek varsayılanlar; `config.yaml` / `.env` üzerinden ayarlanabilir):
  - **DÜŞÜK (LOW):** kuyruk < 8 ve bekleme < 30 sn
  - **ORTA (MEDIUM):** arada kalan durumlar
  - **YÜKSEK (HIGH):** kuyruk ≥ `Q_HIGH` (20) veya bekleme ≥ 60 sn
- Kararsız plan geçişlerini (flapping) önleyen üç mekanizma:
  1. **Ardışık pencere (`N_CONSEC = 3`):** Yoğunluğun tek bir anlık sıçramayla değil, art arda 3 pencere boyunca sürmesi.
  2. **Hysteresis (`Q_HIGH = 20`, `Q_HIGH_EXIT = 14`):** Yüksek yoğunluğa giriş eşiği ile çıkış eşiği arasında tampon bant bırakılması.
  3. **Minimum bekleme süresi (`MIN_HOLD_SEC = 60`):** Bir plan değişikliğinden sonra en az 60 sim-saniye yeni değişiklik yapılmaması.
- Hedef plan seçimi: `HIGH` durumunda kuyruğu büyük yön (`queue_ns > queue_ew` ise `ns_prio`, aksi halde `ew_prio`), rahatlayınca `normal`.
- `fixed` mod davranışı: karar servisi aynı analiz ve eşik değerlendirmesini yapar, `traffic.events` üzerine `applied: false` kaydı düşer ancak `sumo-bridge` planı değiştirmez.

**Yer Tutucular:**
- Pilot koşular sonrası nihai seçilen eşik değerleri tablosu (`J1`, `J2`, `J3` bazında): `[DOLDURULACAK]`
- Durum geçiş diyagramı (state machine): `[DOLDURULACAK]`

---

## 6. Deneysel Tasarım

**Bu bölümde yazılacak noktalar:**
- Tam faktöriyel deney matrisi: **3 senaryo** (`s0_normal`, `s1_surge`, `s2_closure`) × **2 kontrol modu** (`fixed`, `adaptive`) × **3 seed** (`1`, `2`, `3`) = **18 koşu**.
- Adil karşılaştırma koşulları:
  - Sabit ve adaptif koşularda birebir aynı ağ dosyası, rota dosyası, seed, simülasyon süresi (`SIM_END = 3600` sim-sn) ve hız (`SIM_SPEED = 5`).
  - Sabit zamanlı koşuların da aynı Kafka → Spark → Decision → ClickHouse boru hattından geçirilmesi (`CONTROL_MODE=fixed`).
  - Her koşunun benzersiz `run_id` (`${SCENARIO}_${CONTROL_MODE}_seed${SEED}`) ile izole edilmesi.
- Ölçülen metrikler ve veri kaynakları:
  - **Trafik metrikleri:** Bekleme süresi (`tripinfo.xml → waitingTime`), seyahat süresi (`duration`, `timeLoss`), duruş sayısı (`waitingCount`), throughput (`summary.xml → arrived`), kuyruk uzunluğu (`queue.xml` / ClickHouse `metrics`), ortalama hız (`metrics.speed_avg`).
  - **Sistem metrikleri:** Uçtan uca gecikme (`applied_at - window_last_ts`), ara adım gecikmeleri (`spark = emitted_at - window_last_ts`, `decision = decided_at - emitted_at`, `apply = applied_at - decided_at`), kayıt/saniye ve akış sürekliliği (beklenen vs. gelen kayıt, boşluk olan saniyeler, consumer lag).
- İyileşme yüzdesi formülü:
  - Düşük olan iyi metrikler (bekleme, kuyruk, seyahat süresi, duruş): `(sabit - adaptif) / sabit × 100`
  - Yüksek olan iyi metrikler (throughput, hız): `(adaptif - sabit) / sabit × 100`
- Test donanımı (CPU, RAM, işletim sistemi, Docker sürümü): `[DOLDURULACAK]`

---

## 7. Sonuçlar

> **Hatırlatma:** Yalnızca ekran görüntüsü değil, 3 seed ortalaması ± standart sapma içeren sayısal tablolar ve `analysis/compare.py` tarafından üretilen grafikler eklenmelidir. Gecikme dağılımı için yalnızca ortalama değil **ortalama, medyan ve p95** birlikte raporlanır.

### 7.1 Trafik Performansı Karşılaştırması (3 Seed Ortalaması ± Std)

| Senaryo | Metrik | Sabit Zamanlı (`fixed`) | Adaptif (`adaptive`) | İyileşme (%) |
|---|---|---|---|---|
| `s0_normal` | Ort. Bekleme Süresi (sn) | `[DOLDURULACAK]` | `[DOLDURULACAK]` | `[DOLDURULACAK]` |
| `s0_normal` | Ort. Seyahat Süresi (sn) | `[DOLDURULACAK]` | `[DOLDURULACAK]` | `[DOLDURULACAK]` |
| `s0_normal` | Ort. Duruş Sayısı | `[DOLDURULACAK]` | `[DOLDURULACAK]` | `[DOLDURULACAK]` |
| `s0_normal` | Throughput (araç/saat) | `[DOLDURULACAK]` | `[DOLDURULACAK]` | `[DOLDURULACAK]` |
| `s0_normal` | Ort. / Maks. Kuyruk | `[DOLDURULACAK]` | `[DOLDURULACAK]` | `[DOLDURULACAK]` |
| `s0_normal` | Ort. Hız (m/sn) | `[DOLDURULACAK]` | `[DOLDURULACAK]` | `[DOLDURULACAK]` |
| `s1_surge` | Ort. Bekleme Süresi (sn) | `[DOLDURULACAK]` | `[DOLDURULACAK]` | `[DOLDURULACAK]` |
| `s1_surge` | Ort. Seyahat Süresi (sn) | `[DOLDURULACAK]` | `[DOLDURULACAK]` | `[DOLDURULACAK]` |
| `s1_surge` | Ort. Duruş Sayısı | `[DOLDURULACAK]` | `[DOLDURULACAK]` | `[DOLDURULACAK]` |
| `s1_surge` | Throughput (araç/saat) | `[DOLDURULACAK]` | `[DOLDURULACAK]` | `[DOLDURULACAK]` |
| `s1_surge` | Ort. / Maks. Kuyruk | `[DOLDURULACAK]` | `[DOLDURULACAK]` | `[DOLDURULACAK]` |
| `s1_surge` | Ort. Hız (m/sn) | `[DOLDURULACAK]` | `[DOLDURULACAK]` | `[DOLDURULACAK]` |
| `s2_closure` | Ort. Bekleme Süresi (sn) | `[DOLDURULACAK]` | `[DOLDURULACAK]` | `[DOLDURULACAK]` |
| `s2_closure` | Ort. Seyahat Süresi (sn) | `[DOLDURULACAK]` | `[DOLDURULACAK]` | `[DOLDURULACAK]` |
| `s2_closure` | Ort. Duruş Sayısı | `[DOLDURULACAK]` | `[DOLDURULACAK]` | `[DOLDURULACAK]` |
| `s2_closure` | Throughput (araç/saat) | `[DOLDURULACAK]` | `[DOLDURULACAK]` | `[DOLDURULACAK]` |
| `s2_closure` | Ort. / Maks. Kuyruk | `[DOLDURULACAK]` | `[DOLDURULACAK]` | `[DOLDURULACAK]` |
| `s2_closure` | Ort. Hız (m/sn) | `[DOLDURULACAK]` | `[DOLDURULACAK]` | `[DOLDURULACAK]` |

### 7.2 Sistem Performansı ve Gecikme Dağılımı

| Aşama / Metrik | Ortalama | Medyan (p50) | p95 | Birim |
|---|---|---|---|---|
| Spark Pencere + Watermark (`emitted_at - window_last_ts`) | `[DOLDURULACAK]` | `[DOLDURULACAK]` | `[DOLDURULACAK]` | sn |
| Karar Servisi (`decided_at - emitted_at`) | `[DOLDURULACAK]` | `[DOLDURULACAK]` | `[DOLDURULACAK]` | sn |
| Bridge Uygulama (`applied_at - decided_at`) | `[DOLDURULACAK]` | `[DOLDURULACAK]` | `[DOLDURULACAK]` | sn |
| **Uçtan Uca Gecikme (`applied_at - window_last_ts`)** | `[DOLDURULACAK]` | `[DOLDURULACAK]` | `[DOLDURULACAK]` | sn |
| Akış Hızı (Kayıt/saniye — `traffic.raw`) | `[DOLDURULACAK]` | `[DOLDURULACAK]` | `[DOLDURULACAK]` | kayıt/sn |
| Akış Sürekliliği (Gelen / Beklenen Kayıt Oranı) | `[DOLDURULACAK]` | — | — | % |

### 7.3 Grafik Yer Tutucuları

- `[DOLDURULACAK: Şekil 4 — Senaryo bazında sabit vs. adaptif bekleme süresi ve throughput çubuk grafikleri]`
- `[DOLDURULACAK: Şekil 5 — S1 (ani talep) ve S2 (bozulma) için zaman serisi kuyruk uzunluğu ve plan geçiş noktaları]`
- `[DOLDURULACAK: Şekil 6 — Uçtan uca gecikme histogramı / kutu grafiği ve ara adım darboğaz kırılımı]`

---

## 8. Tartışma

**Bu bölümde yazılacak noktalar:**
- **Adaptif kontrol nerede işe yaradı / nerede fark yaratmadı?**
  - Normal trafikte (`s0_normal`) dengeli akış nedeniyle sabit zamanlı kontrolle belirgin bir fark çıkmaması beklenen ve sağlıklı bir sonuçtur; gereksiz plan değişimi yapılmadığı vurgulanır.
  - Yoğunluk (`s1_surge`) ve bozulma (`s2_closure`) senaryolarında elde edilen kazanımlar veya beklenmedik durumlar dürüstçe yorumlanır.
- **Parametre ve mimari seçimlerinin etkisi:**
  - `WINDOW_SEC` (10 sn), `WATERMARK_SEC` (2 sn) ve `TRIGGER_SEC` (1 sn) değerlerinin uçtan uca gecikmeye doğrudan katkısı.
  - `Q_HIGH`, `Q_HIGH_EXIT`, `N_CONSEC` ve `MIN_HOLD_SEC` ayarlarının flapping önleme ile tepki süresi arasındaki dengesi.
  - Darboğaz analizi: gecikmenin hangi aşamadan (Spark pencere kapanışı vs. karar vs. TraCI uygulaması) kaynaklandığı.
- **Sınırlılıklar ve gelecek çalışmalar:**
  - Sentetik trafik talebinin gerçek sensör/kamera verisine kıyasla sınırlılıkları.
  - Kavşakların bağımsız eşiklerle yönetilmesi (koridor genelinde yeşil dalga / koordineli ofset optimizasyonu eklenebilir).
  - Tek broker Kafka ve local-mode Spark ortamının ölçeklenme sınırları.

**Yer Tutucular:**
- Bulguların yorumu: `[DOLDURULACAK: deney sonuçlarına göre 3–4 paragraf]`

---

## 9. Kaynaklar ve Kullanılan Araçlar

**Bu bölümde yazılacak noktalar:**
- **Harita ve Veri Kaynağı:** OpenStreetMap katkıcıları (ODbL 1.0), proje içi sentetik SUMO rota akışları.
- **Simülasyon:** Lopez, P. A., et al. (2018). *Microscopic Traffic Simulation using SUMO*. IEEE ITSC. (Eclipse SUMO, `netconvert`, `TraCI`, `sumolib` — EPL-2.0).
- **Büyük Veri ve İzleme Altyapısı:**
  - Apache Kafka `3.8.0` (KRaft, Apache-2.0)
  - Apache Spark `3.5.1` Structured Streaming + `spark-sql-kafka-0-10_2.12:3.5.1` (Apache-2.0)
  - ClickHouse `24.8` (Apache-2.0)
  - Grafana `11.2.0` (AGPL-3.0) + `grafana-clickhouse-datasource` (Apache-2.0)
  - Docker & Docker Compose
- **Python Kütüphaneleri:** Python `3.11`, `confluent-kafka==2.5.3`, `PyYAML`, `pandas`, `matplotlib`.
- **Akademik / Teknik Referanslar:** `[DOLDURULACAK: varsa ek literatür kaynakları]`
