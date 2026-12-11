# BSM 461 — Büyük Veriye Giriş Dönem Projesi

## Gerçek Zamanlı Satış ve Stok Takibi

**Şube:** 2. Öğretim A (`2A`) | **Grup Kodu:** `G211210575` | **Şablon:** 2 (`satis`)  
**Kaynak Kit:** [BSM 461 Başlangıç Kiti](https://github.com/sumeyyekaynak/bsm461-proje-kit)

Bu projede bir mağaza zincirindeki satış, iade ve stok girişi olaylarını işleyen uçtan uca bir büyük veri hattı kurulmuştur. Anlık olaylar **Apache Kafka 4.0** ve **Spark 3.5.3 Structured Streaming** ile işlenip **MongoDB 7.0** servis deposuna ve **S3 (SeaweedFS)** ham arşivine aktarılır; geçmiş 14 günlük 3.000.000 olay ise **Parquet (ZSTD)**, **Delta Lake 3.2.1** ve **Spark Batch** ile analiz edilir.

---

## 1. Grup ve İş Bölümü

| Üye | Ad Soyad | Öğrenci Numarası | Birincil Sorumluluk | Onay |
|---|---|---|---|---|
| Üye 1 | Khalid Almuanen | `G211210575` | Z1 ilk hesaplar, Z2, Z4, Z5, Z7 (depolama, Parquet, Batch, Delta) | Onaylandı |
| Üye 2 | Fatmagül Kurt | `G231210048` | Z3, Z6, Z8, Z9 (Kafka bölümleme, MongoDB servis deposu, Streaming, pano) | Onaylandı |
| Üye 3 | Polad Hatamov | `B231210559` | Z10 (veri kalitesi, KVKK, grafikler), raporun bütünleştirilmesi | Onaylandı |

**Ortak çalışmalar:** Z0 mimari ve garanti tablosu, Z11 kırılma deneyleri, Z12 YZ kullanım beyanı, bütünleştirme ve sunum.

---

## 2. Senaryo Koşulları (`kanit/senaryo.txt`)

| Koşul | Değer |
|---|---:|
| Ortalama olay hızı | 200 olay/s |
| Tepe yük | 800 olay/s (4 kat) |
| Akış uyarı hedefi | En fazla 120 saniye |
| Geç gelen olaylar | %15, en fazla 30 dakika |
| Geç veri nedeniyle kabul edilen kayıp | 0 olay (ham arşiv + uzlaştırma ile) |
| Ham veri saklama | 1.095 gün |
| Servis sorgusu hedefi | p99 ≤ 200 ms |

---

## 3. Başlangıç Kitine Göre Yapılan Değişiklikler

1. **`docker-compose.yml`:**
   - SeaweedFS `s3` healthcheck adresi Windows/WSL2 kararlılığı için `127.0.0.1:9333/cluster/status` yapıldı.
   - `spark` servisi `araclar/Dockerfile.spark` üzerinden `pymongo==4.10.1` kurulu `bsm461-spark:3.5.3-pymongo` imajını kullanacak şekilde güncellendi (Z8 → Z6 MongoDB yazımı için).
2. **`araclar/Dockerfile`:**
   - `matplotlib==3.9.2` eklendi (Z9 pano ve Z10 grafikleri için) ve DuckDB `httpfs` eklentisi imaja gömüldü.
3. **`is/akis_iskelet.py`:**
   - İki akış sorusu (S1 kritik stok, S2 1 saatlik net ciro), bileşik MongoDB `_id` (`magaza_id_urun_id`), `IXSCAN` indeksleri, watermark uyumlu tekrar giderme (`olay_zamani` + iş alanları), opsiyonel `--konu`, `--pencere`, `--tetikleme`, `--ham-arsiv` ve `--sure-sn` desteği eklendi.
4. **`is/toplu_is.py`:**
   - Şablon 2 (`satis`) için açık `StructType` şema, birebir tekrar temizleme, iki toplu analiz sorusu (B1 ürün/kategori + B2 mağaza iade oranı boyut `JOIN`), `explain(mode="formatted")` ve 8 bölümlü çarpıklık kontrolü tamamlandı.

---

## 4. Sıfırdan Kurulum ve Çalıştırma (Windows PowerShell)

### 4.1. Gereksinimler
- Git, Docker Desktop (WSL 2 etkin, en az 5–7 GB Docker RAM) ve internet bağlantısı (ilk imaj ve Spark Ivy paketleri için).

### 4.2. Altyapıyı Ayağa Kaldırma ve Doğrulama
```powershell
git clone https://github.com/khalidAlmuanen/BSM461_Proje_2A_G211210575.git
cd BSM461_Proje_2A_G211210575

docker compose --profile servis up -d --build
docker compose ps

docker compose exec -T araclar python araclar/dogrula.py
docker compose exec -T spark spark-submit --master local[2] --conf spark.executor.heartbeatInterval=60s --conf spark.network.timeout=600s is/dogrula_spark.py
```

> **Windows / 4-CPU Notu:** Yoğun yük altında `spark-submit` için `--master local[2] --conf spark.executor.heartbeatInterval=60s --conf spark.network.timeout=600s` bayrakları önerilir (bkz. `kanit/z5_sonuc_ve_karar.md` §7).

### 4.3. Senaryo Kartı ve Toplu Veri Üretimi (3.000.000 Olay, 14 Gün)
```powershell
docker compose exec -T araclar python araclar/senaryo.py --grup G211210575 --sablon satis
docker compose exec -T araclar python araclar/uretici.py --grup G211210575 --sablon satis --toplu 3000000 --gun 14
docker compose exec -T spark spark-submit is/toplu_is.py --sablon satis
```

### 4.4. Z2, Z4, Z5, Z7 ve Z10 Toplu Hat Analizleri

> **Tarihi kanıt koruması:** Depoda kayıtlı `kanit/*.csv` ve `kanit/*.png` dosyaları korunur. Temiz klondan yeniden çalıştırıldığında betikler yeni çıktıları otomatik olarak `kanit/yeniden_calistirma/` altına (veya `--cikti-dizin` ile verilen klasöre) yazar.

```powershell
# Z2/Z4: Biçim, kodek ve küçük dosya deneyleri
docker compose exec -T araclar python araclar/adim6_kodek_deneyi.py --cikti-dizin /kit/kanit/yeniden_calistirma
docker compose exec -T araclar python araclar/adim6_format_deneyi.py --cikti-dizin /kit/kanit/yeniden_calistirma
docker compose exec -T araclar python araclar/adim6_dosya_birlestirme.py --cikti-dizin /kit/kanit/yeniden_calistirma
docker compose exec -T araclar python araclar/adim6_birlestirme_performans.py --cikti-dizin /kit/kanit/yeniden_calistirma

# Z5: İki Batch sorusu, explain-1.txt, Spark UI ve performans kıyaslaması
docker compose exec -T spark spark-submit --conf spark.executor.heartbeatInterval=60s --conf spark.network.timeout=600s is/z5_batch1_urun_kategori.py --cikti-dizin /kit/kanit/yeniden_calistirma
docker compose exec -T spark spark-submit --conf spark.executor.heartbeatInterval=60s --conf spark.network.timeout=600s is/z5_batch2_iade_orani.py --cikti-dizin /kit/kanit/yeniden_calistirma
docker compose exec -T spark spark-submit --conf spark.executor.heartbeatInterval=60s --conf spark.network.timeout=600s is/z5_auto8_auto20_dogrulama.py --cikti-dizin /kit/kanit/yeniden_calistirma
docker compose exec -T spark spark-submit --conf spark.executor.heartbeatInterval=60s --conf spark.network.timeout=600s is/z5_explain_ve_ui.py --cikti-dizin /kit/kanit/yeniden_calistirma

# Z7: Delta Lake sürümleme ve Time Travel (tarihi tablo varsa otomatik izole yol açar)
docker compose exec -T spark spark-submit --conf spark.executor.heartbeatInterval=60s --conf spark.network.timeout=600s is/z7_delta_surum_kontrol.py

# Z10: Veri kalitesi sayımı ve iki Batch grafiği
docker compose exec -T araclar python analiz/z10_veri_kalitesi.py --cikti-dizin /kit/kanit/yeniden_calistirma
docker compose exec -T araclar python analiz/z10_grafikler.py --girdi-dizin /kit/kanit/yeniden_calistirma --cikti-dizin /kit/kanit/yeniden_calistirma
```

### 4.5. Z3, Z6, Z8 ve Z9 Akış Hattı, MongoDB ve Pano
```powershell
# Z3: Çarpıklık, birebir tekrar ve sıcak nokta (tuzlama) önce/sonra ölçümü (8 bölüm, Spark hash simülasyonu)
docker compose exec -T spark spark-submit --master local[2] --conf spark.executor.heartbeatInterval=60s --conf spark.network.timeout=600s analiz/z3_carpiklik_olcumu.py --cikti-dizin /kit/kanit/yeniden_calistirma

# Z8: 6 bölümlü Kafka konusu oluşturma ve akış üretimi
docker compose exec -T kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --create --if-not-exists --topic satislar-z8 --partitions 6 --replication-factor 1
docker compose exec -T araclar python araclar/uretici.py --grup G211210575 --sablon satis --konu satislar-z8 --hiz 100 --sure 45

# Z8 -> Z6: Spark Structured Streaming -> MongoDB + Temizlenmiş Olay Arşivi
docker compose exec -T spark spark-submit --conf spark.executor.heartbeatInterval=60s --conf spark.network.timeout=600s is/akis_iskelet.py --sablon satis --konu satislar-z8 --cikti mongo --watermark "30 minutes" --pencere "1 hour" --tetikleme "10 seconds" --ham-arsiv "s3a://islenmis/z8_deney/ham_arsiv_z8/" --sure-sn 40

# Z6 + Z9: MongoDB IXSCAN p50/p95/p99 ölçümü ve pano görseli
docker compose exec -T araclar python analiz/servis_ve_pano.py --db bsm461_satis --cikti /kit/kanit/yeniden_calistirma/z9_pano.png

# Z8 Watermark (%15 vs %30 geç veri) -> Kapalı Pencere Uzlaştırması (izole konular ve S3 yolları)
docker compose exec -T kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --create --if-not-exists --topic satislar-z8-wm15-temiz --partitions 6 --replication-factor 1
docker compose exec -T kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --create --if-not-exists --topic satislar-z8-wm30-temiz --partitions 6 --replication-factor 1
docker compose exec -T araclar python araclar/uretici.py --grup G211210575 --sablon satis --konu satislar-z8-wm15-temiz --hiz 50 --sure 30 --gec-orani 0.15 --gec-en-fazla-dk 30
docker compose exec -T araclar python araclar/uretici.py --grup G211210575 --sablon satis --konu satislar-z8-wm30-temiz --hiz 50 --sure 30 --gec-orani 0.30 --gec-en-fazla-dk 30
docker compose exec -T spark spark-submit --conf spark.executor.heartbeatInterval=60s --conf spark.network.timeout=600s is/z8_watermark_deney.py --konu satislar-z8-wm15-temiz --watermark "2 minutes" --cikti-yol "s3a://islenmis/z8_deney_temiz/v2_wm15_2m/" --checkpoint "s3a://islenmis/_checkpoint/z8_temiz_wm15_2m/" --ham-arsiv "s3a://islenmis/z8_deney_temiz/v2_wm15_arsiv/"
docker compose exec -T spark spark-submit --conf spark.executor.heartbeatInterval=60s --conf spark.network.timeout=600s is/z8_watermark_deney.py --konu satislar-z8-wm30-temiz --watermark "2 minutes" --cikti-yol "s3a://islenmis/z8_deney_temiz/v2_wm30_2m/" --checkpoint "s3a://islenmis/_checkpoint/z8_temiz_wm30_2m/" --ham-arsiv "s3a://islenmis/z8_deney_temiz/v2_wm30_arsiv/"
docker compose exec -T araclar python analiz/z8_uzlastirma.py --s3-kok z8_deney_temiz --cikti-dizin /kit/kanit/yeniden_calistirma
```

---

## 5. Özet Ölçüm ve Kanıt Tablosu (`kanit/olcumler.csv`)

| Bileşen | Temel Ölçüm / Bulgu | Kanıt Dosyası |
|---|---|---|
| **Z0** | Doldurulmuş mimari şema ve garanti tablosu (sürümlerle) | `kanit/mimari_taslak.md` |
| **Z1** | 1.095 gün: ~2,895 TB ham JSON · ~0,204 TB Parquet ZSTD | `kanit/z1_olcek_raporu.md` |
| **Z2** | JSONL 399,31 MiB (3,10 s) → Parquet ZSTD 28,16 MiB (0,31 s, -%92,95, 9,9×) | `kanit/z2_format_olcumleri.csv`, `kanit/z2_kodek_olcumleri.csv` |
| **Z3** | 8 bölüm sıcak nokta: `urun_id` 2,65× → bileşik 1,48× / tuzlama 1,16× (-%56,0; 2.809.981 olay, toplam/ciro sabit) · 6p `urun_id` 1,69× ve 8p `magaza_id` 1,71× (gerçek Kafka ölçümü değil, Spark hash simülasyonunda bulunmuştur) | `analiz/z3_carpiklik_olcumu.py`, `kanit/z3_tuzlama_olcumu.csv`, `kanit/z5_partition_dagilimi.csv` |
| **Z4** | 98 küçük dosya (1,364 s) → 14 dosya (0,750 s, 1,82× hızlanma) | `kanit/z4_performans_olcumleri.csv` |
| **Z5** | AUTO20 (7,698 s) vs AUTO8 (9,319 s, -%17,4) vs SortMerge20 (18,754 s) | `kanit/explain-1.txt`, `kanit/spark-ui-stages.png`, `kanit/spark-ui-task-dist.png` |
| **Z6** | MongoDB `IXSCAN`, 1.883 stok belgesi (20 mağaza), **p99 = 7,55 ms** (≤ 200 ms) | `kanit/z6_z8_z9_rapor.md`, `kanit/olcumler.csv` |
| **Z7** | Delta v0/v1 Time Travel + `docker kill` (137): Delta korundu, Parquet 0 dosya | `kanit/z7_sonuc_ve_karar.md`, `kanit/z7_deney_ozeti.csv` |
| **Z8** | Watermark %15→134 (%8,95) vs %30→243 (%16,22) atıldı; kapalı pencere uzlaştırma (+117 / +238 işlem); S3 restart 201/201 | `kanit/z8_watermark_deney.txt`, `kanit/z8_uzlastirma_sonuc.csv`, `kanit/z8_restart_deney.txt` |
| **Z9** | 2 panelli canlı stok/ciro panosu (MongoDB kaynaklı) | `kanit/z9_pano.png` |
| **Z10** | 5.944 birebir tekrar + 5.997 kirli kayıt (ayrık değil: 11 kayıt kesişir → 5.986 tekil kirli, 2.988.070 tamamen temiz tekil), KVKK ön değerlendirmesi ve 2 Batch grafiği | `kanit/z10_veri_kalitesi.csv`, `kanit/z10_batch1_urun_kategori.png`, `kanit/z10_batch2_iade_oranlari.png` |
| **Z11** | Kafka kesintisi (10/10 gönderilemedi, 2 s hizmet kurtarma) + 800 olay/s & %50 geç veri stresi (5.182 lag, 2.942 WM) | `kanit/kirilma-deneyi-kafka.log`, `kanit/kirilma-deneyi-stres.log`, `kanit/kirilma-deneyi-*-okunabilir.txt`, `kanit/z11_kirilma_raporu.md` |

---

## 6. Temiz Klon Doğrulama Prosedürü (Başka Makinede)

Mevcut çalışma makinesindeki tarihi Docker hacimlerini (`kafka-veri`, `s3-veri`, `mongo-veri`) korumak için sıfırdan temiz-klon deneyi başka bir makinede veya izole bir Docker ortamında yapılmalıdır:

1. Boş bir klasöre depoyu klonlayın (`git clone ... && cd BSM461_Proje_2A_G211210575`).
2. `docker compose --profile servis up -d --build` ile imajları sıfırdan kurup servisleri başlatın.
3. Bölüm 4.2–4.5 komutlarını sırayla çalıştırın; tüm betikler depodaki tarihi `kanit/` dosyalarına dokunmadan çıktılarını `kanit/yeniden_calistirma/` altına yazar.
4. `kanit/yeniden_calistirma/` çıktılarını depodaki `kanit/` referans tablolarıyla karşılaştırın.

---

## 7. Güvenli Durdurma

```powershell
docker compose --profile servis stop
```

> **Uyarı:** `docker compose down -v` komutu tüm Docker hacimlerini (`kafka-veri`, `s3-veri`, `mongo-veri`) siler; bilinçli sıfırlama yapılmıyorsa kullanılmamalıdır.
