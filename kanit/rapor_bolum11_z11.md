# 11. Bu sistem nerede kırılır? (Z11)

> TASLAK. Satırlar bu proje sırasında gerçekten gözlenen olaylara dayanır; "Ne yaparsınız" sütunu ve yorumlar sizin gerekçenizdir, kendi cümlenizle yazın.

## 11.1 Kırılma noktaları tablosu

| # | Kırılma noktası | Tetikleyen | Belirtisi — neye bakınca görülür | Ne yaparız (üretimde) | Durum |
|---|---|---|---|---|---|
| 1 | Tek Kafka broker (RF=1) | Broker kapanır (`docker compose stop kafka`, ~45 sn) | Üretici günlüğü: `Failed to resolve 'kafka:29092'`, `Connection refused`, sonra `Coordinator load in progress: retrying`. Spark günlüğü: `Current batch is falling behind` (tetik 30 sn; batch 45,99 sn ve 58,13 sn sürdü). `kafka-get-offsets` toplamı 6.018, Mongo toplamı 6.000 | 3 broker, RF=3, `min.insync.replicas=2`; üretici zaman aşımı ve tampon ayarı; tüketici gecikmesi (lag) için alarm | **Denendi** (A2) |
| 2 | Kısa watermark | Geç olaylar (kartta %15, ≤30 dk) watermark'tan sonra gelir | Akış sayımı gönderilenden az: watermark 2 dk, %15 geç → 15.000 gönderilen, 13.180 sayılan (%12,13 eksik); %30 geç → 11.341 sayılan (%24,39 eksik); %50 geç → 8.920 sayılan (%40,53 eksik); watermark 40 dk, %15 geç → 15.000 sayılan (0 eksik). Geç oran arttıkça eksik büyüyor: %12,13 → %24,39 → %40,53 | Watermark ≥ gecikme üst sınırı (30 dk) + pay; kesinleşmiş sonuç için geç veri düzeltmesi; durum belleği izlenir | **Denendi** (Z8) |
| 3 | Checkpoint ile konunun kaybolması | Kafka konusu silinip yeniden oluşturulur, checkpoint eski kalır | Spark: `Partition satislar-2's offset was changed from 1955 to 1060, some data may have been missed` (`failOnDataLoss`) | Konu silinirse checkpoint de yeniden başlatılır; `failOnDataLoss=false` ile susturulmaz, çünkü gerçek kaybı gizler | **Gözlendi** (kazara, 2 kez) |
| 4 | Başlangıç ofseti `latest` | Spark hazır olmadan üretici başlar | 6.000 gönderilen, Mongo'da 5.150 (850 eksik, %14,2); aynı koşul `earliest` ile 6.000 = 6.000 | `earliest` + checkpoint; üretimde başlangıç sırası ve offset politikası belgelenir | **Gözlendi**; nedeni (Spark'ın ilk batch'i öncesi olayların okunmaması) `earliest` karşılaştırmasıyla destekleniyor, ayrıca kanıtlanmadı |
| 5 | MongoDB kapanır (servis deposu) | `docker compose stop mongo` (00:31:18-00:31:50, 32 sn) | Spark iki sorgusu da Mongo kapandıktan ~25 sn sonra çöktü (`ServerSelectionTimeoutError`: durmuş konteynerin adı çözülemedi; `foreachBatch` içinde yeniden deneme yok). Aynı checkpoint ile yeniden başlatılınca Kafka 6.018, Mongo 6.000, iki okuma aynı. | Süreç kendi kendine toparlanmıyor, elle yeniden başlatma gerekiyor. Veri kaybı ve çift sayım yok (checkpoint + idempotent upsert). Zayıflık: yeniden deneme/denetleyici yok. | **Denendi** |
| 6 | Tepe yük (800 olay/s) | Üretici `--hiz 800`, 120 sn, 96.000 olay; tetik 30 sn | Mongo toplamı her tetikte ~24.000 artarak 800 → 24.000 → 47.200 → 71.200 → 94.400 → 96.000 ilerledi; ilk 96.000 okuması 00:59:37. Kafka toplamı 96.199 (199 tekrar), Mongo 96.000. Spark günlüğünde `Current batch is falling behind` satırı yok. Üretici 00:59:01'de bitti; Mongo toplamı 00:59:25'te 94.400, 00:59:37'de 96.000 → yetişme süresi 24-36 sn (okuma aralığı ~12 sn; tetik 30 sn ile uyumlu, kart sınırı 120 sn'nin altında) | Bu yükte tek makinede Spark tetiğe yetişti; kayıp ve çift sayım yok. Gerçek ölçek için bölüm sayısı ve Spark çekirdek/yürütücü sayısı artırılır; gecikme (lag) alarmı kurulur. Sınır: ölçüm toplam sayıdan çıkarıldı, olay başına uçtan uca gecikme doğrudan ölçülmedi | **Denendi** |

Tablo, "en az üç kırılma noktası, en az biri denenmiş" şartını fazlasıyla karşılıyor: 1, 2, 3, 4, 5 ve 6. satırların hepsi gözlendi ya da denendi.

## 11.2 Deney 1 ayrıntısı: Kafka durdurma

**Yöntem.** Spark (mongo kipi, 1 dk tumbling pencere, watermark 40 dk, `earliest`, yeni checkpoint) çalışırken üretici (50 olay/s, 120 sn, `--kirli-orani 0`) başlatıldı; üretici başladıktan ~40 sn sonra `docker compose stop kafka` (komut 12,6 sn sürdü), 30 sn beklenip 23:37:55'te `start`. Kapalı kalma ≈ 23:37:10 – 23:37:55 (~45 sn).
Kanıt: `kanit/kirilma-deneyi-kafka2-uretici.txt`, `kanit/kirilma-deneyi-kafka2-spark.txt`, `kanit/kirilma-deneyi-kafka-kontrol.txt`.

**Sonuç (ölçüldü):**

| Büyüklük | Değer |
|---|---|
| Üreticinin gönderdiği | 6.000 olay |
| Kafka'da (3 bölüm offset toplamı: 1.547 + 2.382 + 2.089) | 6.018 olay (18 üretici tekrarı) |
| Mongo `islem_sayisi` toplamı (iki okuma, 40 sn arayla) | 6.000 |
| Kayıp / çift sayım | yok |

**Yorum.**
- 45 sn'lik kesintide üretici tamponladı ve yeniden denedi; Kafka dönünce olaylar teslim edildi. Spark çökmedi, batch'leri 46 ve 58 sn'ye uzadı (tetik 30 sn) ve kaldığı yerden devam etti.
- Kartın 120 sn uyarı süresi bu kesinti sırasında sağlanamamış olabilir (batch süresi tetiği aştı); uyarı gecikmesi bu kesinti dışında, boşta sistemde ayrıca ölçüldü (12,1–26,2 sn, bölüm 8.3); kesinti sırasındaki uyarı gecikmesi ölçülmedi.
- Sınır: tek deneme, tek broker, yaklaşık 45 sn kesinti. Üretici zaman aşımı (`message.timeout.ms`) aşılacak kadar uzun bir kesintide olayların düşüp düşmeyeceğini denemedik, "kayıp olmaz" iddiası yapılamaz.
- Aynı koşuda üretici günlüğündeki ilk "Failed to resolve" satırı kesintiden birkaç saniye sonra başlıyor; Kafka kapalıyken kapsayıcı adı çözülemiyor, geri gelince `Connection refused` (başlıyor) → `Coordinator load in progress` (hazırlanıyor) → normal.
- Bu deney, Z0 garanti tablosundaki "Üretici → Kafka" ve "Kafka → Spark" satırlarının kitteki davranışını doğruluyor; üretimde RF=1 olmasaydı broker kaybında veri kaybı riski ayrıca tartışılır.
