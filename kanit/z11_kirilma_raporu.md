# BSM 461 — Z11 "Bu Sistem Nerede Kırılır?" Kırılma Analizi ve Deney Raporu

**Grup Kodu:** G211210575 | **Şube:** 2A | **Şablon:** 2 (`satis`) | **Tarih:** 2026-12-08

## 1. Sistemin Kırılma Noktaları Tablosu (En Az 3 Nokta)

| # | Kırılma Noktası | Tetikleyen Ne? | Belirtisi Ne — Neye Bakınca Görürsünüz? | Gerçek Sistemde Ne Yaparsınız? |
|---|---|---|---|---|
| 1 | **Tek Kafka Broker (`RF=1`)** *(Gerçek deney yapıldı)* | Broker konteyneri durur veya disk/ağ arızası yaşar (`docker compose stop kafka`) | Üreticide `KafkaError{_MSG_TIMED_OUT}` ve `Failed to resolve 'kafka:29092'`; tüketici gecikmesi (lag) artar, akış durur | En az 3 broker'lı küme, `replication.factor=3`, `min.insync.replicas=2`, üretici tarafında yerel tampon/yeniden deneme ve Dead-Letter Queue |
| 2 | **Tek Makine Spark Streaming + %50 Geç Veri** *(Gerçek deney yapıldı)* | Tepe yük (800 olay/s, 4×) ve yüksek geç veri oranı (`--gec-orani 0.50`) | `ProcessingTimeExecutor: Current batch is falling behind` (3 s tetikleme için 20,765 s), 90 s'de 12.033 mesajın yalnızca 6.851'i işlenebilir; 2 dk watermark 2.942 olayı atar | Çok düğümlü Spark executor ölçekleme (en az 6 çekirdek / 6 Kafka bölümü), dinamik kaynak tahsisi, ham arşiv + periyodik toplu uzlaştırma |
| 3 | **Düz Parquet `overwrite` + Tek S3 Düğümü** *(Z7'de gerçek deney yapıldı)* | Yazma işi yarıda kesilir (`docker kill`, ExitCode 137) veya SeaweedFS düğümü erişilemez olur | Parquet klasöründe 0 veri dosyası kalır, Spark okuması `AnalysisException: UNABLE_TO_INFER_SCHEMA` ile çöker; S3 durduğunda tüm Batch/Checkpoint yazımları durur | Tablo katmanında zorunlu Delta Lake (`_delta_log` atomik commit); nesne deposunda çok düğümlü S3/MinIO/bulut nesne deposu + erasure coding ve çapraz bölge replikasyonu |
| 4 | **MongoDB Monoton Anahtar / Tek Düğüm** | Tek MongoDB örneğinin çökmesi veya yüksek eşzamanlı yazmada indeks/shard darboğazı | Pano sorgu p99 gecikmesi > 200 ms olur veya `ServerSelectionTimeoutError` döner | 3 düğümlü MongoDB Replica Set (`w: "majority"`), okuma tercihlerinin ikincil düğümlere dağıtılması, bileşik indeksler ve karma (hashed) shard anahtarı |

## 2. Gerçek Kırılma Deneyi 1 — Kafka Broker Kesintisi (`kanit/kirilma-deneyi-kafka.log`)

- **Öncesi:** İzole `satislar-z11-kafka` konusuna (6 bölüm, RF=1) 10 olay gönderildi ve başarıyla teslim edildi.
- **Kırılma anı (`docker compose stop kafka`):** `acks=all`, `enable.idempotence=True`, `message.timeout.ms=5000` ayarlı üretici 10 mesaj göndermeyi denedi. **10/10 mesaj 5,00 saniyede başarısız oldu** (`KafkaError{code=_MSG_TIMED_OUT, val=-192, str="Local: Message timed out"}` ve `Failed to resolve 'kafka:29092'`).
- **Kurtarma (`docker compose start kafka`):** Broker ~2 saniyede yeniden erişilebilir oldu; ilk üretimde geçici `Broker: Coordinator load in progress: retrying` uyarısı idempotent üretici tarafından otomatik aşıldı ve 10 yeni olay başarıyla yazıldı.
- **Doğrulama:** `kafka-get-offsets.sh` çıktısında 6 bölüm toplamı **20 mesaj** (`2+2+0+4+6+6`) ölçüldü. Önceki 10 mesaj kalıcı `kafka-veri` hacminde korundu, ancak **kesinti sırasındaki 10 mesaj kalıcı olarak kayboldu**. Yani `docker compose start kafka` yalnızca **hizmet kurtarma (service recovery, ~2 s)** sağlamıştır; **tam veri kurtarma (full data recovery) sağlanmamıştır**. Senaryo kartındaki "hiçbir olay kaybolmamalı" koşulu tek broker (`RF=1`) kurulumunda karşılanamaz.

## 3. Gerçek Kırılma Deneyi 2 — Tepe Yük (800 olay/s) + %50 Geç Veri (`kanit/kirilma-deneyi-stres.log`)

- **Komut:** `uretici.py --grup G211210575 --sablon satis --konu satislar-z11-stres --hiz 800 --sure 15 --gec-orani 0.50 --gec-en-fazla-dk 30`
- **Gözlem 1 (Kafka vs Spark):** Üretici **12.000** olay (Kafka'da tekrarlarla **12.033** mesaj) **15,49 saniyede** (efektif **774,9 olay/s**) Kafka'ya yazabildi; Kafka bu yükü taşıdı. Buna karşılık Spark Structured Streaming (`local[*]`) **20,765 saniyeye** kadar süren mikro-yığın gecikmeleriyle (`Current batch is falling behind`) geride kaldı ve 90 saniyelik test süresinde yalnızca **6.851 / 12.033 (%56,9)** mesajı tüketebildi.
- **Gözlem 2 (%50 Geç Veri Etkisi):** 2 dakikalık watermark altında işlenen olaylardan **2.942 olay** watermark tarafından atıldı (toplam 11.978 tekil olayın %24,56'sı; işlenen kısmın yaklaşık %43'ü). Bu sonuç, kısa watermark'ın yüksek gecikme altında ciddi veri kaybına yol açtığını ve ham arşiv + toplu uzlaştırma katmanının zorunlu olduğunu deneysel olarak kanıtlar.
