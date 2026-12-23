# Teslim Kontrol Listesi (25 Aralık 2026, 17.00'den Önce)

> **Tampon Gün Kuralı:** 25 Aralık sabahı temiz bir bilgisayarda (veya temiz çalışma dizininde) `git clone` → `docker compose up -d` testi yapılmadan teslim edilmez.

---

## 1. Sistem Kontrol Listesi

- [ ] Gerçek konumdan (OSM) alınmış en az 3 bağlantılı sinyalize kavşak (`J1`, `J2`, `J3`) hazır ve doğrulanmış
- [ ] 1 normal (`s0_normal`) + 2 yoğunluk/bozulma (`s1_surge`, `s2_closure`) senaryosu tekrarlanabilir şekilde çalışıyor
- [ ] `TraCI → Kafka → Spark → karar → SUMO` kapalı döngüsü kesintisiz çalışıyor
- [ ] Karar mantığı Spark dışında, ayrı `decision` servisinde çalışıyor (ML/RL yok)
- [ ] Eşik + ardışık pencere (`N_CONSEC`) + hysteresis (`Q_HIGH` / `Q_HIGH_EXIT`) + minimum bekleme aralığı (`MIN_HOLD_SEC`) uygulanmış
- [ ] Tüm ayarlar config dosyalarında (`.env.example`, `networks/<ag>/config.yaml`); topic ve servis adları açık, mutlak yol yok
- [ ] ClickHouse'a (`traffic.raw`, `traffic.metrics`, `traffic.decisions`) veri akıyor; Grafana provisioning panelleri eksiksiz açılıyor
- [ ] Uçtan uca gecikme (`applied_at - window_last_ts`) ve ara adım zaman damgaları kaydediliyor
- [ ] Tüm sistem tek `docker compose up -d` komutuyla ayağa kalkıyor

---

## 2. Deney, Rapor ve Repo Kontrol Listesi

- [ ] 18 koşu (3 senaryo × 2 mod × 3 seed) tamamlandı; sabit ve adaptif modlarda rota, süre ve başlangıç koşulları birebir aynı
- [ ] Sonuçlar tablo + grafiklerle (yalnızca ekran görüntüsü değil) ve yüzde iyileşme hesaplarıyla raporlandı
- [ ] Final raporu (`docs/report.pdf`) tüm 9 zorunlu bölümü eksiksiz içeriyor
- [ ] Mimari ve veri akışı diyagramı ekip tarafından çizildi *(mevcut `docs/architecture.png` yalnızca geçici taslaktır; teslim öncesi ekip çizimiyle değiştirilmelidir)*
- [ ] Harita, veri kaynağı, üçüncü taraf kütüphaneler ve lisansları (OSM ODbL vb.) belirtildi
- [ ] `README.md` çalıştırma adımlarını içeriyor ve **grup üyelerinin isimleri veya öğrenci numaraları KESİNLİKLE yok**
- [ ] Commit geçmişi proje süresince düzenli ve **ekip üyesi sayısına orantılı**
- [ ] Temiz bir bilgisayarda `git clone` + çalıştırma testi yapıldı ve doğrulandı
- [ ] Teslim **25 Aralık 2026 saat 17.00'den önce** tamamlandı

---

## 3. Kritik Riskler (0 Alma Sebepleri) Ön Kontrolü

- [ ] **Son teslim zamanı:** Tüm teslimatlar **25 Aralık 2026 saat 17.00** öncesinde tamamlandı
- [ ] **İntihal yok:** Kod, mimari diyagram ve rapor metni özgün; kullanılan açık kaynak araçlar kaynakçada belirtildi
- [ ] **Orantılı commit:** `git shortlog -sn` çıktısında commit sayıları **ekip üyesi sayısına orantılı** ve düzenli; son gün tek kişinin toplu push'u yok
- [ ] **README anonimliği:** `README.md` içinde hiçbir isim veya öğrenci numarası geçmiyor
- [ ] **Ortak geliştirme:** Ayrı ayrı proje birleştirme değil, tek repo üzerinde `feature/*` dalları ve PR'lar üzerinden geliştirildi

---

## 4. Sunum Hazırlığı (28 Aralık – 8 Ocak)

- [ ] Canlı demo akışı test edildi (`docker compose up -d` → Grafana canlı izleme → plan geçişi görünümü)
- [ ] Canlı demo sırasında ağ/donanım sorunu yaşanması ihtimaline karşı **yedek kaydedilmiş demo videosu** hazırlandı
- [ ] Her ekip üyesi kendi sorumlu olduğu modülü ve sistemin genel mimarisini anlatabilecek şekilde hazırlandı

---

## 5. Sık Karşılaşılan Sorunlar — Teslim Öncesi Hızlı Doğrulama

| Kontrol Noktası | Beklenen Durum |
|---|---|
| OSM kavşak geometrisi / ışıkları | `netedit` ile doğrulanmış, sarı fazlar (3–4 sn) korunmuş |
| Spark pencere zamanı | `event_time` (`run_start + sim_time`) üzerinde, `SIM_SPEED` ile dengelenmiş |
| Flapping (sürekli plan değişimi) | Hysteresis + `N_CONSEC` + `MIN_HOLD_SEC` aktif |
| TraCI tek bağlantı kuralı | Yalnızca `sumo-bridge` TraCI'ye bağlanıyor |
| Spark ↔ Kafka sürüm uyumu | `3.5.1` + `spark-sql-kafka-0-10_2.12:3.5.1` Dockerfile'da sabit |
| Bellek tüketimi | Tek broker Kafka, Spark local mode, ClickHouse bellek limiti; Docker RAM ≥ 6–8 GB |
| Taşınabilirlik | Mutlak yol yok, imaj sürümleri sabit, Grafana provisioning repoda |
