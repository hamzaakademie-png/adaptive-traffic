# Git İş Akışı ve Temiz Klon Testi Rehberi

Bu rehber, proje geliştirme süresince repo düzenini, ekip içi katkının dengesini ve teslim öncesi temiz klon doğrulamasını standartlaştırmak için hazırlanmıştır.

---

## 1. Dal (Branch) Düzeni

- Geliştirme tek repo üzerinde ve tek dalda (`main`) yürütülür; ayrı özellik dalı veya Pull Request kullanılmamıştır.
- Her commit tek bir parçayı (bir servis dosyası, bir betik, bir belge) içerir; böylece geçmişten neyin ne zaman eklendiği okunabilir.
- Push'tan önce uzaktaki değişiklikler alınır:
  ```bash
  git pull --rebase origin main
  git push origin main
  ```

---

## 2. Commit Mesaj Stili

Kısa, Türkçe ve tek satırlık özetler kullanılır. Mesaj önce ilgili parçayı, sonra yapılan işi söyler:

```text
<parça>: <kısa açıklama>
```

**Repodan örnekler:**
- `SUMO köprüsü: TraCI ile şerit verisini Kafka'ya yayınlama ve kontrol komutlarını uygulama`
- `README: çalıştırma adımları, deney ve görsel simülasyon komutları`

---
## 3. Üyeler Arası Dengeli Commit Uyarısı

> **Kritik Kural (0 Alma Sebebi):** Commit sayısı ekip üyesi sayısına orantılı ve proje takvimine (6–25 Aralık) yayılı olmalıdır. Son gün tek bir kişinin tüm projeyi tek seferde push'laması veya ayrı geliştirilen kodların son anda yapıştırılması proje değerlendirmesinde **0 alma sebebidir**.

- Her ekip üyesi proje süresince kendi modülünde **düzenli ve küçük commit** (hedef: günlük en az 1–2 anlamlı commit) atmalıdır.
- Herkes kendi GitHub hesabıyla (`git config user.name` / `user.email` doğru ayarlı) commit atmalıdır.
- Katkı dengesini periyodik olarak şu komutla kontrol edin:
  ```bash
  git shortlog -sn --all
  ```

### Ekip İş Bölümü (2 Kişi)

| Üye | Sorumluluk Alanı |
|---|---|
| **Üye A** | SUMO ağı ve senaryolar (`networks/`), `sumo_bridge`, `decision`, Docker Compose, deney betikleri (`experiments/`), `README.md` |
| **Üye B** | Spark işi (`spark_job/`), ClickHouse şeması (`clickhouse/`), Grafana (`grafana/`), analiz (`analysis/`), final raporu |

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
   - Provisioned dashboard'un elle veri kaynağı eklemeden otomatik yüklendiğini ve 9 panelin canlı veri gösterdiğini doğrulayın.
5. **Temizlik:**
   ```bash
   docker compose down -v
   ```

### Temiz Klon Testi Başarı Kriterleri

- [ ] Hiçbir mutlak dosya yolu hatası alınmadı
- [ ] İmaj veya paket indirme/sürüm uyumsuzluğu yaşanmadı
- [ ] Grafana dashboard'ları elle ayar gerektirmeden açıldı
- [ ] `README.md` içindeki komutlar birebir çalıştı
