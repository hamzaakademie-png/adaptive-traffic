# Docker RAM Bütçesi ve Windows / Docker Desktop Notları

## 1. Servis Bazlı RAM Bütçesi (Toplam Hedef: 6–8 GB)

`docker-compose.yml` içindeki üst sınırlar (`deploy.resources.limits.memory`), 8 GB RAM ayrılmış bir Docker Desktop ortamında tüm servislerin OOM (Out of Memory) olmadan çalışması için ayarlanmıştır:

| Servis | RAM Limiti | Not |
| --- | --- | --- |
| `kafka` | `768m` | Tek broker KRaft (`KAFKA_HEAP_OPTS=-Xms256m -Xmx512m`) |
| `kafka-init` | `384m` | Yalnızca başlangıçta çalışır, topic'leri oluşturup çıkar |
| `clickhouse` | `1536m` | Kafka engine + MergeTree tabloları; 18 koşu boyunca yeterli |
| `grafana` | `512m` | ClickHouse eklentisi ilk açılışta indirilir |
| `spark` | `2048m` | `local[2]` modu, `SPARK_DRIVER_MEMORY=1g`, `shuffle.partitions=4` |
| `decision` | `384m` | Hafif Python Kafka consumer/producer |
| `sumo-bridge` | `768m` | Headless SUMO + TraCI; koşu bitince kapanır |
| **Çalışan toplam tavan** | **~6.0 GB** | `kafka-init` çıktıktan sonra eşzamanlı tavan ~6.0 GB (tipik kullanım ~3–4 GB) |

### RAM Sıkıntısı Olursa Hızlı Ayarlar
- `.env` içinde `SPARK_DRIVER_MEMORY=768m` ve `SPARK_MASTER=local[1]` yapılabilir.
- ClickHouse için `1536m` yerine `1024m` denenebilir (18 koşuluk küçük veri setinde yeterlidir).
- Deneyler arasında eski checkpoint birikmesini önlemek için gerekirse `docker compose down -v` yerine yalnızca `spark_checkpoints` hacmi temizlenebilir.

---

## 2. Windows ve Docker Desktop (WSL2) Notları

### `.wslconfig` ile Bellek Sınırı
Docker Desktop, Windows'ta WSL2 arka ucunu kullanır. En az **6–8 GB RAM** ayırın:

`C:\Users\<kullanici>\.wslconfig` dosyası (yoksa oluşturun):
```ini
[wsl2]
memory=8GB
processors=4
swap=2GB
```
Değişiklikten sonra PowerShell'de `wsl --shutdown` çalıştırıp Docker Desktop'ı yeniden başlatın.

### Satır Sonu (CRLF / LF) Uyarısı
- `experiments/run_all.sh` ve Linux container içinde çalışan script'ler **LF** satır sonu kullanmalıdır (`CRLF` bash'te `\r` hatasına yol açar).
- Repoda `.gitattributes` içine `*.sh text eol=lf` eklenmesi önerilir.
- Windows kullanıcıları için `experiments/run_all.ps1` (Faz 7) doğrudan PowerShell'de çalışır.

### Bind Mount ve Disk Performansı
- Proje klasörü `OneDrive` altındaysa OneDrive senkronizasyonu `results/` dosyalarını kilitleyebilir veya yavaşlatabilir. Nihai 18 koşuluk deney çalıştırılırken reponun OneDrive dışı bir yerel dizinde (ör. `C:\dev\adaptive-traffic`) veya WSL2 dosya sisteminde klonlanması önerilir.
- `docker-compose.yml` içinde hiçbir mutlak yol yoktur; tüm mount'lar `./networks`, `./results`, `./clickhouse/init.sql`, `./grafana/provisioning` şeklinde görelidir.

### Port Çakışmaları
Aşağıdaki host portlarının boş olduğundan emin olun:
- `3000`: Grafana web arayüzü (`http://localhost:3000`, varsayılan `admin` / `admin`)
- `8123` ve `9000`: ClickHouse HTTP ve Native portları (`analysis/compare.py` ve yerel sorgular için)
- `19092`: Kafka dış erişim portu (host'tan yerel test / debug için; container içi iletişim `kafka:9092` üzerinden gider)

### `sumo-bridge` Tekrarlı Deney Koşuları
- İlk `docker compose up -d` komutu altyapıyı ve `.env` içindeki varsayılan tek koşuyu başlatır.
- Deney serisinde (`experiments/run_all.sh` veya `run_all.ps1`) her koşu şu şekilde çalıştırılır:
  - Bash:
    `SCENARIO=s1_surge CONTROL_MODE=adaptive SEED=2 docker compose run --rm sumo-bridge`
  - PowerShell:
    `$env:SCENARIO="s1_surge"; $env:CONTROL_MODE="adaptive"; $env:SEED="2"; docker compose run --rm sumo-bridge`
- `sumo-bridge` servisinde kasıtlı olarak `container_name` tanımlanmamıştır ve `restart: "no"` verilmiştir; böylece `docker compose run --rm` çakışma olmadan art arda çalışır.
