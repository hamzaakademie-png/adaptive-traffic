# Spark Pencere, Watermark ve Trigger Parametrelerinin Gecikmeye Etkisi

Adaptif trafik sinyal kontrolünde Spark Structured Streaming, `traffic.raw` konusundan gelen şerit verilerini `event_time` üzerinde sabit uzunluklu (tumbling) pencerelerle özetler ve `append` modunda `traffic.metrics` konusuna yazar. Sistem gecikmesinin Spark bileşeni (`t1 - t0 = emitted_at - last_ts_wall`), bu üç parametrenin doğrudan bir fonksiyonudur.

## 1. Pencere Süresi (`WINDOW_SEC`, varsayılan: 10 sim-sn)
- `append` modunda Spark, bir `[t, t + W)` penceresi kapanmadan ve kesinleşmeden çıktı üretmez.
- Penceredeki **ilk kayıt** için gecikmeye tam bir pencere süresi (`W`), **son kayıt** (`last_ts_wall`) için ise pencerenin kapanma anına kadar kalan süre eklenir.
- **Ödünleşim:** Kısa pencere (`W = 5 sn`) tepki süresini azaltır ancak tek bir yeşil/kırmızı faz geçişindeki anlık dalgalanmalar (gürültü) kuyruk ortalamasını bozabilir. Uzun pencere (`W = 30 sn`) gürültüyü yumuşatır fakat ani talep artışlarının (`S1`) tespitini geciktirir.

## 2. Watermark Süresi (`WATERMARK_SEC`, varsayılan: 2 sim-sn)
- Spark, `[t, t + W)` penceresini ancak global watermark `t + W` değerini aştığında kapatıp `append` ile yayınlar:
  $$\text{watermark} = \max(\text{event\_time}) - D_{\text{watermark}} > t + W$$
- Dolayısıyla `WATERMARK_SEC`, her pencerenin kapanışına **doğrudan** eklenen bir bekleme süresidir (`+2 sim-sn`).
- Simülasyon gerçek zamandan `SIM_SPEED` kat hızlı çalıştığından (`SIM_SPEED = 5`), 2 simülasyon saniyelik watermark gerçek saatte yaklaşık `2 / 5 = 0.4 sn` bekleme üretir; `SIM_SPEED = 1` olsaydı bu bekleme tam `2.0 sn` olurdu.
- **Ödünleşim:** `WATERMARK_SEC = 0` gecikmeyi en aza indirir ancak ağ/Kafka kaynaklı ufak sıralama bozulmalarında geç gelen şerit kayıtlarını düşürür. Yüksek watermark (`10 sn`) geç veriyi korur ama karar döngüsünü yavaşlatır.

## 3. Trigger Aralığı (`TRIGGER_SEC`, varsayılan: 1 gerçek sn)
- `processingTime = T` tetikleyicisi, Spark'ın yeni mikro-batch başlatma sıklığını belirler.
- Bir pencerenin kapanmasını sağlayacak olay Kafka'ya ulaştıktan sonra bir sonraki tetiklemeye kadar ortalama `T / 2`, en kötü durumda `T` gerçek saniye beklenir. Ayrıca mikro-batch'in durum deposu (state store) okuma/yazma ve shuffle yürütme süresi (`t_exec`) buna eklenir.
- **Ödünleşim:** Çok küçük trigger (`0.2–0.5 sn`) gecikmeyi azaltır fakat boş veya çok küçük mikro-batch'lerle CPU ve checkpoint I/O yükünü artırır. Büyük trigger (`5 sn`) kaynak tüketimini düşürür ama uçtan uca gecikmeyi belirgin biçimde büyütür.

## 4. Toplam Spark Gecikmesi Özeti
Penceredeki son kaydın üretilmesinden (`last_ts_wall`) pencerenin Kafka'ya yazılmasına (`emitted_at`) kadar geçen gerçek zaman gecikmesi yaklaşık olarak:

$$\Delta t_{\text{spark}} = \text{emitted\_at} - \text{last\_ts\_wall} \approx \frac{D_{\text{watermark}}}{\text{SIM\_SPEED}} + [0, T_{\text{trigger}}] + t_{\text{exec}}$$

Varsayılan ayarlarla (`WINDOW_SEC=10`, `WATERMARK_SEC=2`, `TRIGGER_SEC=1`, `SIM_SPEED=5`), son kayıttan sonra beklenen Spark gecikmesi teorik olarak ~`0.4 sn` (watermark) + `0–1.0 sn` (trigger) + mikro-batch yürütme süresi (~`0.1–0.4 sn`) mertebesindedir. Bu değerin deneylerde medyan ve p95 olarak ölçülmesi, gerçek sistem darboğazının Spark pencerelemesinde mi yoksa karar/uygulama katmanında mı olduğunu açıkça ortaya koyar.
