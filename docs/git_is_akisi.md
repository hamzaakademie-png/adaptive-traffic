# Git İş Akışı ve Temiz Klon Testi Rehberi

Bu rehber, proje geliştirme süresince repo düzenini, ekip içi katkının dengesini ve teslim öncesi temiz klon doğrulamasını standartlaştırmak için hazırlanmıştır.

---

## 1. Dal (Branch) ve Pull Request Stratejisi

- **`main` dalı korumalıdır:** Doğrudan `main` üzerine push atılmaz.
- Her görev veya faz parçası için `main` dalından yeni bir özellik dalı açılır:
  - `feature/network-izmit`
  - `feature/docker-infra`
  - `feature/sumo-bridge`
  - `feature/spark-metrics`
  - `feature/decision-service`
  - `feature/clickhouse-grafana`
  - `feature/experiments-analysis`
  - `docs/readme-report`
- İş bittiğinde Pull Request (PR) açılır; en az bir başka ekip üyesi gözden geçirip onayladıktan sonra `main` dalına birleştirilir.
- Büyük ve tek parça PR'lar yerine küçük, test edilebilir ve tek sorumluluğa odaklanan PR'lar tercih edilir.

---

## 2. Commit Mesaj Stili

Conventional Commits benzeri kısa ve açıklayıcı Türkçe/İngilizce tek satırlık özetler kullanılır:

```text
<tip>(<kapsam>): <kısa açıklama>
```

**Örnekler:**
- `feat(bridge): lane metriklerini Kafka'ya gönder`
- `fix(spark): watermark süresini config'ten oku`
- `feat(decision): hysteresis ve minimum bekleme kontrolü eklendi`
- `feat(grafana): ClickHouse datasource ve dashboard provisioning eklendi`
- `docs(readme): çalıştırma adımları eklendi`
- `chore(docker): sabit imaj sürümleri ve sağlık kontrolleri tanımlandı`

---

## 3. Üyeler Arası Dengeli Commit Uyarısı

> **Kritik Kural (0 Alma Sebebi):** Commit sayısı ekip üyesi sayısına orantılı ve proje takvimine (6–25 Aralık) yayılı olmalıdır. Son gün tek bir kişinin tüm projeyi tek seferde push'laması veya ayrı geliştirilen kodların son anda yapıştırılması proje değerlendirmesinde **0 alma sebebidir**.

- Her ekip üyesi proje süresince kendi modülünde **düzenli ve küçük commit** (hedef: günlük en az 1–2 anlamlı commit) atmalıdır.
- Herkes kendi GitHub hesabıyla (`git config user.name` / `user.email` doğru ayarlı) commit atmalıdır.
- Katkı dengesini periyodik olarak şu komutla kontrol edin:
  ```bash
  git shortlog -sn --all
  ```

### Örnek Ekip İş Bölümü

| Üye | Sorumluluk Alanı (3 Kişilik Ekip) |
|---|---|
| **Üye A** | SUMO ağı (`networks/`), senaryolar, `sumo-bridge`, deney koşucusu (`experiments/`) |
| **Üye B** | Docker Compose, Kafka, Spark işi (`spark_job/`), ClickHouse şeması (`clickhouse/`) |
| **Üye C** | Karar servisi (`decision/`), Grafana provisioning, analiz betikleri (`analysis/`), rapor |

*(2 kişilik ekipte B ve C sorumlulukları paylaşılır. `README.md` ve final raporu tüm üyelerin katkısıyla tamamlanır.)*

---

## 4. Temiz Klon Testi Adımları (Teslimden Önce Zorunlu)

Teslimden önce (özellikle 25 Aralık sabahı tampon günde) tercihen projeyi daha önce çalıştırmamış başka bir bilgisayarda veya tamamen temiz bir klasörde aşağıdaki adımlar uygulanır:

### Adım 1: Temiz Klonlama ve Ortam Hazırlama

**Linux / macOS (Bash):**
```bash
git clone <REPO_URL> adaptive-traffic-clean-test
cd adaptive-traffic-clean-test
cp .env.example .env
```

**Windows (PowerShell):**
```powershell
git clone <REPO_URL> adaptive-traffic-clean-test
Set-Location adaptive-traffic-clean-test
Copy-Item .env.example .env
```

### Adım 2: Tüm Sistemi Tek Komutla Ayağa Kaldırma

```bash
docker compose up -d --build
```

### Adım 3: Doğrulama Kontrolleri

1. **Konteyner sağlığı:**
   ```bash
   docker compose ps
   ```
   `kafka`, `spark`, `decision`, `clickhouse`, `grafana` ve `sumo-bridge` servislerinin hata vermeden çalıştığını doğrulayın (`kafka-init` 0 çıkış koduyla tamamlanmış olmalıdır).
2. **Log kontrolü:**
   ```bash
   docker compose logs --tail=50 sumo-bridge spark decision
   ```
   Bağlantı hatası, eksik dosya yolu veya şema ayrıştırma hatası olmadığını kontrol edin.
3. **ClickHouse veri akışı kontrolü:**
   ```bash
   docker compose exec clickhouse clickhouse-client --query "SELECT 'raw', count() FROM traffic.raw UNION ALL SELECT 'metrics', count() FROM traffic.metrics UNION ALL SELECT 'decisions', count() FROM traffic.decisions"
   ```
   `raw` ve `metrics` (adaptif veya yoğun senaryoda `decisions`) satır sayılarının arttığını doğrulayın.
4. **Grafana erişimi:**
   - Tarayıcıda `http://localhost:3000` adresini açın (`admin` / `admin`).
   - Provisioned dashboard'un elle veri kaynağı eklemeden otomatik yüklendiğini ve 6 zorunlu panelin canlı veri gösterdiğini doğrulayın.
5. **Temizlik:**
   ```bash
   docker compose down -v
   ```

### Temiz Klon Testi Başarı Kriterleri

- [ ] Hiçbir mutlak dosya yolu hatası alınmadı
- [ ] İmaj veya paket indirme/sürüm uyumsuzluğu yaşanmadı
- [ ] Grafana dashboard'ları elle ayar gerektirmeden açıldı
- [ ] `README.md` içindeki komutlar birebir çalıştı
