# BSM 461 — Z11 "Bu Sistem Nerede Kırılır?" Kırılma Analizi ve Deney Raporu

**Grup Kodu:** G211210575 | **Şube:** 2A | **Şablon:** 2 (`satis`) | **Tarih:** 2026-12-08

## 1. Sistemin Kırılma Noktaları Tablosu (En Az 3 Nokta)

| # | Kırılma Noktası | Tetikleyen Ne? | Belirtisi Ne — Neye Bakınca Görürsünüz? | Gerçek Sistemde Ne Yaparsınız? |
|---|---|---|---|---|
| 1 | **Tek Kafka Broker (`RF=1`)** *(Gerçek deney yapıldı)* | Broker konteyneri durur veya disk/ağ arızası yaşar (`docker compose stop kafka`) | Üreticide `KafkaError{_MSG_TIMED_OUT}` ve `Failed to resolve 'kafka:29092'`; tüketici gecikmesi (lag) artar, akış durur | En az 3 broker'lı küme, `replication.factor=3`, `min.insync.replicas=2`, üretici tarafında yerel tampon/yeniden deneme ve Dead-Letter Queue |
| 2 | **Tek Makine Spark Streaming + %50 Geç Veri** *(Gerçek deney yapıldı)* | Tepe yük (800 olay/s, 4×) ve yüksek geç veri oranı (`--gec-orani 0.50`) | `ProcessingTimeExecutor: Current batch is falling behind` (3 s tetikleme için 20,765 s), 90 s'de 12.033 mesajın yalnızca 6.851'i işlenebilir; 2 dk watermark 2.942 olayı atar | Çok düğümlü Spark executor ölçekleme (en az 6 çekirdek / 6 Kafka bölümü), dinamik kaynak tahsisi, ham arşiv + periyodik toplu uzlaştırma |
| 3 | **Düz Parquet `overwrite` + Tek S3 Düğümü** *(Z7'de gerçek deney yapıldı)* | Yazma işi yarıda kesilir (`docker kill`, ExitCode 137) veya SeaweedFS düğümü erişilemez olur | Parquet klasöründe 0 veri dosyası kalır, Spark okuması `AnalysisException: UNABLE_TO_INFER_SCHEMA` ile çöker; S3 durduğunda tüm Batch/Checkpoint yazımları durur | Tablo katmanında zorunlu Delta Lake (`_delta_log` atomik commit); nesne deposunda çok düğümlü S3/MinIO/bulut nesne deposu + erasure coding ve çapraz bölge replikasyonu |
| 4 | **MongoDB Monoton Anahtar / Tek Düğüm** | Tek MongoDB örneğinin çökmesi veya yüksek eşzamanlı yazmada indeks/shard darboğazı | Pano sorgu p99 gecikmesi > 200 ms olur veya `ServerSelectionTimeoutError` döner | 3 düğümlü MongoDB Replica Set (`w: "majority"`), okuma tercihlerinin ikincil düğümlere dağıtılması, bileşik indeksler ve karma (hashed) shard anahtarı |

## 2. Gerçek Kırılma Deneyi 1 — Kafka Broker Kesintisi (`kanit/kirilma-deneyi-kafka.log` · okunabilir kopya: `kanit/kirilma-deneyi-kafka-okunabilir.txt`)

- **Öncesi:** İzole `satislar-z11-kafka` konusuna (6 bölüm, RF=1) **10 olay** gönderildi ve Kafka'da saklandı.
- **Kırılma anı (`docker compose stop kafka`):** `acks=all`, `enable.idempotence=True`, `message.timeout.ms=5000` ayarlı üretici **10 mesaj** göndermeyi denedi. **10/10 mesaj 5,00 saniyede gönderilemedi** (`KafkaError{code=_MSG_TIMED_OUT, val=-192, str="Local: Message timed out"}` ve `Failed to resolve 'kafka:29092'`).
- **Kurtarma (`docker compose start kafka`):** Broker ~2 saniyede yeniden erişilebilir oldu; geçici `Broker: Coordinator load in progress: retrying` uyarısı idempotent üretici tarafından aşıldı ve **10 yeni olay** saklandı.
- **Üç Durumun Ayrımı:** `kafka-get-offsets.sh` toplam **20 saklanan mesaj** (`2+2+0+4+6+6`) gösterdi: (1) kesinti öncesi Kafka'nın onayladığı **10 mesaj** `kafka-veri` hacminde korundu, (2) kesinti sırasındaki **10 gönderim denemesi** `_MSG_TIMED_OUT` nedeniyle başarısız oldu ve broker onayı almadı, (3) hizmet geri geldikten sonra **10 yeni mesaj** başarıyla yazılıp saklandı. Deney, başarısız olan 10 gönderim denemesinin yeniden iletildiğini kanıtlamamıştır; dolayısıyla `docker compose start kafka` ile sağlanan **hizmet kurtarma (~2 s)**, üreticinin kesinti sırasında göndermeyi denediği tüm olayların kurtarılacağını garanti etmez.

## 3. Gerçek Kırılma Deneyi 2 — Tepe Yük (800 olay/s) + %50 Geç Veri (`kanit/kirilma-deneyi-stres.log` · okunabilir kopya: `kanit/kirilma-deneyi-stres-okunabilir.txt`)

- **Komut:** `uretici.py --grup G211210575 --sablon satis --konu satislar-z11-stres --hiz 800 --sure 15 --gec-orani 0.50 --gec-en-fazla-dk 30`
- **Ölçülen kesin dağılım:**
  - **Kafka'da saklanan toplam mesaj:** **12.033** (üretici bildirimi 12.000 + 33 tekrar; 22 kirli kayıt -> 11.978 geçerli tekil olay). Üretim süresi **15,49 s** (efektif **774,9 olay/s** — Kafka bu yükü taşıdı).
  - **Spark tarafından 90 s penceresinde işlenen:** **6.851** mesaj (`%56,9`), `ProcessingTimeExecutor: Current batch is falling behind` (3 s tetikleme için **20,765 s**'ye kadar gecikme).
  - **Ölçüm bitiminde işlenmeden kuyrukta kalan (consumer lag):** **5.182** mesaj (`12.033 - 6.851`). Bu mesajlar Kafka'da durmaktadır; kaybolmamış, ancak Spark geride kaldığı için henüz tüketilmemiştir.
  - **2 dk watermark tarafından atılan:** İşlenen 6.851 olay içinden **2.942 olay** (işlenen girdinin **~%42,9**'u) watermark tarafından düşürülmüştür. Bu sonuç, yüksek geç veri ve tek makine darboğazında hem tüketici gecikmesinin biriktiğini hem de kısa watermark'ın ağır analitik veri kaybına yol açtığını kanıtlar.
