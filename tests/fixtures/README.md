# SAHTE / MOCK TEST VERİSİ (Gerçek SUMO Çıktısı Değildir)

> **UYARI:** Bu klasör altındaki tüm XML dosyaları (`results/<run_id>/tripinfo.xml`, `summary.xml`, `queue.xml`) ve bunlardan üretilen örnek çıktılar (`sample_output/`) **tamamen sentetik/sahte test verisidir**. Yalnızca `analysis/compare.py` betiğini uçtan uca doğrulamak için üretilmiştir; raporda gerçek deney sonucu olarak **kullanılmamalıdır**.

## İçerik
- `generate_mock_results.py`: 3 senaryo (`s0_normal`, `s1_surge`, `s2_closure`) × 2 mod (`fixed`, `adaptive`) × 3 seed (`1, 2, 3`) = 18 koşu için küçük boyutlu sahte SUMO XML çıktıları üretir.
- `results/<run_id>/`: Üretilmiş sahte `tripinfo.xml`, `summary.xml`, `queue.xml` dosyaları.
- `sample_output/`: `analysis/compare.py` betiğinin bu sahte veriler üzerinde çalıştırılmasıyla üretilen doğrulama CSV ve PNG çıktıları.

## Yeniden Üretme ve Test
```bash
python tests/fixtures/generate_mock_results.py
python analysis/compare.py --results-dir tests/fixtures/results --output-dir tests/fixtures/sample_output --no-clickhouse
```
