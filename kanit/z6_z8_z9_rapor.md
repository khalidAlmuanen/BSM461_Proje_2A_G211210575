# BSM 461 — Z3, Z6, Z8 ve Z9 Gerçek Akış, Servis Deposu ve Pano Raporu

**Grup Kodu:** G211210575 | **Şube:** 2A | **Şablon:** 2 (`satis`) | **Tarih:** 2026-12-08

## 1. Kafka Konu Tasarımı ve Bölümleme (Z3 / Z8)

- **Senaryo koşulları:** Ortalama 200 olay/s, tepe yük 800 olay/s (4 kat).
- **Konu tasarımı:** Orijinal `satislar` konusu (3 bölüm, başlangıç kiti varsayılanı) korunarak izole test ve bütünleştirme için 6 bölümlü `satislar-z8` konusu oluşturuldu (`kanit/kafka_topic_satislar_z8.txt`, `PartitionCount: 6`, `ReplicationFactor: 1`).
- **Anahtar ve çarpıklık:** `uretici.py` varsayılan Kafka anahtarı olarak `urun_id` kullanır. 3 milyon kayıtta 6 bölümde `urun_id` için en dolu/ortalama oranı **1,69x** (`analiz/z3_carpiklik_olcumu.py`) ölçüldü. Sıralama garantisi yalnızca **aynı bölüm içinde** geçerlidir; bölümler arası küresel sıra yoktur.
- **Üretici ayarları:** `acks=all` ve `enable.idempotence=True` varsayılandır. Bu ayarlar ağ yeniden denemelerinde üretici kaynaklı çift yazımı önler; ancak tek broker (`RF=1`) nedeniyle donanım/broker arızasında yüksek erişilebilirlik sağlamaz (Z11'de deneysel olarak kanıtlandı).

## 2. Akış Hattı, Tekrar Giderme ve Çelişen Senaryo Koşulları (Z8)

- **İki akış sorusu (`is/akis_iskelet.py`):**
  1. **S1 (Kritik Stok):** `(magaza_id, urun_id)` bazında net stok değişimi + `s3a://ham/satis_baslangic_stok.csv` başlangıç stoğu ile `mevcut_stok < 20` uyarıları.
  2. **S2 (Saatlik Net Ciro):** 1 saatlik olay-zamanı penceresinde `magaza_id` bazında `satis` (+), `iade` (-) net cirosu (`stok_girisi` ciroya dahil edilmez).
- **Tekrar giderme düzeltmesi:** `uretici.py` her yeniden başlatmada `siparis_id` sayacını `S000000001`'den başlattığı için yalnızca `["siparis_id", "tur"]` ile `dropDuplicates` yapmak yeni olayları silebilmekte ve state'i watermark ile sınırlamamaktaydı. Anahtar `["olay_zamani", "siparis_id", "magaza_id", "urun_id", "adet", "birim_fiyat", "tur"]` olarak güncellendi. `bsm461_keytest` doğrulamasında 7 ham mesajdan (1 birebir tekrar + farklı zamanda aynı `siparis_id` kullanan 2 yeni olay) tam olarak 6 tekil olay korundu (`1_1: net=-8`, `2_1: net=-5`, `1_2: net=-500`, `2_2: net=-500`).
- **120 s uyarı vs 30 dk geç veri vs 0 kayıp çelişkisi:** Fiziksel olarak gerçekleşmesinden 30 dakika sonra sisteme ulaşan bir olay için gerçekleşme anından itibaren 120 saniye içinde uyarı üretmek mümkün değildir. Bu nedenle sistem iki aşamalı tasarım benimser:
  1. **Hız katmanı (İlk sonuç ≤ 120 s):** `trigger="30 seconds"` ve `outputMode("update")` ile gelen olaylar en geç ~30–60 saniyede MongoDB/panoya yansır.
  2. **Sıfır kayıp uzlaştırması (`--ham-arsiv`):** Watermark nedeniyle pencere dışında kalan geç olaylar ham arşiv Parquet yoluna düşürülmeden yazılır ve toplu katmanda yeniden hesaplanarak kesinleştirilir.

## 3. Watermark ve Geç Veri Deneyi (Z8 — `kanit/z8_watermark_deney.txt`)

Aynı sürede (`--hiz 50 --sure 30`, üretici bildirimi: **1.500 olay**) iki geç veri oranı ölçüldü:

| Deney | Geç Oranı | Watermark | Kafka Toplam | Kirli | Tekrar | Geçerli Tekil | Watermark Atılan | Kayıp (%) | Ham Arşiv Uzlaştırma |
|---|---:|---|---:|---:|---:|---:|---:|---:|---:|
| `wm15_2m` | %15 | 2 dk | 1.507 | 2 | 7 | 1.498 | 134 | %8,95 | 1.498 (%0 kayıp) |
| `wm30_2m` | %30 | 2 dk | 1.507 | 2 | 7 | 1.498 | 243 | %16,22 | 1.498 (%0 kayıp) |
| `wm15_30m` | %15 | 30 dk | 1.507 | 2 | 7 | 1.498 | 0 | %0,00 | — |

**Not:** Üretici 1.500 olay bildirmesine rağmen Kafka'da **1.507** mesaj gözlenmiştir; aradaki **7** mesaj üreticinin bilerek ikinci kez gönderdiği tekrarlardır (`tekrar_ayiklanan = 7`).

### 3.1. Gerçek Akış S3 Çıktısı ile Temizlenmiş Arşiv Uzlaştırması (`analiz/z8_uzlastirma.py` → `kanit/z8_uzlastirma_sonuc.csv`)

Mevcut `--ham-arsiv` katmanı, `dropna` ve `adet > 0 & birim_fiyat > 0` temizliğinden geçmiş **geçerli olayları** saklar (kirli/bozuk ham Kafka kayıtlarını değil; tüm ham mesajlar Kafka saklama süresince Kafka'da kalır). Ayrıca arşivde 1.498 tekil olayın bulunması, canlı akış penceresinde kayıp olmadığı anlamına gelmez.

`analiz/z8_uzlastirma.py`, proxy bir tarih kesiti (`MAX-2dk`) yerine doğrudan Spark Streaming'in `append` modunda S3'e kapattığı pencereler ile temizlenmiş arşivden yeniden hesaplanan `(pencere_baslangic, magaza_id)` sonuçlarını birebir karşılaştırmıştır:

- **`wm15_2m` (%15 geç, 26 kapalı pencere):** Akış S3 çıktısı **89 işlem / 246.490,12 TL** (80 mağaza-pencere çifti); aynı 26 kapalı pencerede arşiv yeniden hesabı **206 işlem / 552.501,56 TL** (165 çift) → **kesin kapalı pencere farkı: `+117` işlem ve `+306.011,44 TL`**. (Watermark'ın attığı 134 olaydan kalan 17'si hiç kapanmamış pencerelere düşmüştür; tüm 32 açık+kapalı pencerede arşiv toplamı 1.498 olay / 4.187.905,55 TL'dir.)
- **`wm30_2m` (%30 geç, 28 kapalı pencere):** Akış S3 çıktısı **173 işlem / 454.565,28 TL** (145 çift); aynı 28 kapalı pencerede arşiv yeniden hesabı **411 işlem / 1.130.349,49 TL** (289 çift) → **kesin kapalı pencere farkı: `+238` işlem ve `+675.784,21 TL`**. (Tüm 31 açık+kapalı pencerede arşiv toplamı 1.498 olay / 4.316.794,57 TL'dir.)

**Kapsam sınırı:** Bu yaklaşım, *watermark nedeniyle atılan geçerli olayların* toplu uzlaştırmayla analitik sonuçlara geri kazandırıldığını kanıtlar; broker kesintisi (Z11) veya kirli kayıtlar dâhil koşulsuz küresel "sıfır kayıp" garantisi iddia edilmez.

## 4. S3 Yeniden Başlatma ve Teslim Garantisi Deneyi (Z8 — `kanit/z8_restart_deney.txt`)

- `satislar-z8-restart` konusunda Parti 1 (100 tekil + 5 tekrar + 1 watermark olayı = 106 mesaj) işlendikten sonra akış durduruldu; Parti 2 (106 mesaj) gönderildi ve akış aynı S3 checkpoint (`s3a://islenmis/_checkpoint/z8_restart_s3_v1/`) ile yeniden başlatıldı.
- **Sonuç:** S3 Parquet çıktısında 3 pencerede toplam **201 tekil işlem** (`100 + 1 + 100`) ve **20.010,00 TL** net ciro ölçüldü (**0 kayıp, 0 çift sayım**).
- **Teslim garantisi:** S3 Parquet (FileStreamSink commit log + checkpoint) ve MongoDB (`_id` üzerinde idempotent `ReplaceOne(upsert=True)` + checkpoint) ile akış katmanında **etkili tam-bir-kez (effectively-once)** davranış doğrulandı; ancak tek Kafka broker ve yerel S3 nedeniyle donanım düzeyinde üretim garantisi iddia edilmez.

## 5. Servis Deposu (Z6) ve Pano (Z9)

- **Erişim desenleri:** (1) Kritik stok listesi `stok_durumu.find({kritik_mi: true}).sort({mevcut_stok: 1}).limit(20)` — pano yenileme sıklığında, hedef p99 ≤ 200 ms; (2) En yüksek cirolu mağazalar `saatlik_ciro.find().sort({net_satis_cirosu: -1}).limit(10)` — hedef p99 ≤ 200 ms.
- **Veri modeli ve anahtar düzeltmesi:** `stok_durumu` belgesinin `_id` anahtarı `["urun_id"]` yerine bileşik `magaza_id_urun_id` olarak düzeltildi. `satislar-z8` (4.500 olay) sonrası MongoDB'de **1.883** stok belgesi (**20 mağaza**, **7 kritik kayıt**) ve **40** saatlik ciro belgesi oluştu.
- **İndeksler ve p99 ölçümü:** `kritik_mi_1_mevcut_stok_1` ve `net_satis_cirosu_-1` indeksleri için `explain()` çıktısında **`IXSCAN`** doğrulandı. 1.000 gerçek sorguda **p50 = 2,23 ms**, **p95 = 4,51 ms**, **p99 = 7,55 ms** ölçüldü (≤ 200 ms sınırının çok altında).
- **Shard anahtarı riski:** Üretim ölçeğinde monoton artan `olay_zamani` veya `siparis_id` shard anahtarı seçilirse tüm yeni yazmalar tek shard'da sıcak nokta (hotspot) oluşturur; bunun yerine `{magaza_id: 1, urun_id: "hashed"}` veya bileşik karma anahtar tercih edilmelidir.
- **Pano (`kanit/z9_pano.png`):** `analiz/servis_ve_pano.py`, verisini doğrudan MongoDB `bsm461_satis` veritabanından (Spark Streaming tarafından 30 saniyelik tetikleme ile güncellenen koleksiyonlardan) alır ve sol panelde en düşük kritik stokları, sağ panelde en yüksek cirolu 10 mağazayı gösterir.
