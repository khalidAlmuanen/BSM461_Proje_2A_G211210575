# 8. Akış hattı (Z8)

## 8.1 Konu tasarımı

| Karar | Seçim | Gerekçe |
|---|---|---|
| Konu | `satislar` | Şablon 2 (satış/stok) olay akışı |
| Bölüm sayısı | 3 | Tepe yük 800 olay/s × ~153 bayt/olay (Z1) ≈ 120 KB/s. Bu hız tek bölümün bile altında; bölüm sayısını bant genişliği değil tüketici paralelliği belirler. Tek makinede 3 bölüm üç paralel okuma görevine yeter; gerçek ölçekte bölüm sayısı tüketici sayısıyla birlikte artırılır |
| Anahtar | `urun_id` | Aynı ürünün olayları aynı bölüme düşer; ürün bazında sıralama korunur. Z3 ölçümü: 3 bölümde en dolu/ortalama oranı 1,232 (gerçek Kafka, 48.103 olay) |
| Sıralama garantisi | Yalnızca bölüm içinde | Farklı ürünler arasında küresel sıra yok. Bu hat için gerekmiyor: stok ürün+mağaza bazında toplamaya, ciro pencereye dayanıyor ve ikisi de sıradan bağımsız |

Bileşik anahtar (`magaza_id + urun_id`) denendi: 1,073 oranı ile daha dengeli, ama ürün bazlı sıralamayı bozuyor (bkz. bölüm 6). Kitte ve bu bölümdeki bütün akış deneylerinde kitin varsayılanı `urun_id` kullanıldı (ürün bazlı sıralama korunuyor; 1,232 oranı bu ölçekte kabul edilebilir). Üretimde bileşik anahtarı öneriyoruz (bölüm 6.1); akış deneylerinin sonucunun anahtardan bağımsız olması beklenir ama bileşik anahtarla ayrıca denenmedi.

## 8.2 Üretici ayarları

Kitin üreticisi varsayılan olarak `acks=all` ve idempotent çalışır.

- **Ne sağlar:** `acks=all` mesajın tüm eşzamanlı kopyalara yazıldığını bekler; idempotent mod, yeniden denemelerde aynı mesajın bölüme iki kez yazılmasını engeller.
- **Bedeli:** Her mesaj için ek onay beklenir, gecikme artar. Bu çalışmada `--acks 1` ile **ölçülmedi**, dolayısıyla bedelin sayısı yok.
- **Bu kurulumda:** Tek broker, RF=1; `acks=all` ek bir kopya beklemediği için pratik güvencesi sınırlı. Kafka durdurma deneyinde (bölüm 11) üretici hata alıp yeniden denedi ve 6.000 olayın 6.000'i sonuca ulaştı.
- **Senaryo için doğru seçim mi:** Stok ve ciro "hiçbir olay kaybolmamalı" gerektirdiği için evet: tek bir olayın kaybı stok ve ciroyu yanlış gösterir. Bedel (ek onay gecikmesi) 120 sn uyarı süresinin yanında küçük görünüyor, ama ölçmediğimiz için bu gerekçe nitel kalıyor.

## 8.3 Akış işi: pencere, watermark ve ödünleşim

Tek iş içinde iki sorgu:

| Sorgu | Pencere | Çıktı |
|---|---|---|
| S1: hangi mağaza/ürün kritik stok eşiğinin (20) altına düştü | Pencere yok; mağaza+ürün bazında toplam, durum sınırlı (20 mağaza × 500 ürün) | MongoDB `stok_durumu` (update) |
| S2: mağaza bazında son bir saatlik net satış cirosu | Kayan pencere: 1 saat, 5 dk kayma | MongoDB `saatlik_ciro` (update); isteğe bağlı parquet (append, kesinleşmiş) |

- **Watermark 35 dk:** Üretici olayları en fazla 30 dk geç gönderiyor; 5 dk güvenlik payı eklendi.
- **Ödünleşim:** Uzun watermark kaybı azaltır ama sonucu geciktirir ve durum belleğini büyütür. Mongo (update modu) geçici sonucu ≤ tetik (30 sn) + işlem süresi içinde gösterir; geç olay gelince aynı belge güncellenir. Parquet (append modu) yalnızca pencere sonu + watermark sonrası yazar, yani kesinleşmiş ama ~35 dk geç. Kritik stok sorgusunda pencere yok (durum sonsuz büyümez: 20 mağaza × ~500 ürün), bu yüzden sonuç pencere bitişini beklemez. Ancak tekrar ayıklama aşaması watermark'a bağlı olduğundan, watermark'tan daha eski gelen bir olay bu aşamada atılabilir `[doğrula: Spark 3.5 davranışı]`; kart sınırı içinde (en fazla 30 dk geç, watermark 35 dk) kayıp beklenmez ve bu, Mongo deneylerinde 6.000/6.000 ve 96.000/96.000 sonuçlarıyla uyumludur, ancak watermark 30 dk'nın altına indirilirse stok yolunda da kayıp ortaya çıkabilir (stok yolunda denenmedi). **120 sn uyarı süresi stok yolunda korunur, ciro yolunda geç veri düzeltmesi pahasına**: Mongo'da aynı belge güncellenir.
- **Uyarı gecikmesi (kart: ≤ 120 sn) ölçüldü:** Stoğu eşiğin altına düşüren tek bir satış olayı Kafka'ya yazıldıktan sonra MongoDB'de `kritik_mi = true` görünene kadar geçen süre 6 denemede 12,1–26,2 sn (ortalama 20,3 sn) çıktı; kart sınırı karşılandı. Süre tetik aralığı (30 sn) ile uyumlu: olay bir sonraki tetikte işleniyor. Pano 30 sn'de bir yenilendiği için ekranda görünmesi en kötü yaklaşık 56 sn (hesap, ölçülmedi). **Sınırlar:** sistem boştu (tepe yükte ölçülmedi), yalnızca 6 deneme, süre Kafka'ya yazılma anından sayıldı (kartın 120 sn'yi olay zamanından mı, Kafka'ya varıştan mı saydığı hocaya soruldu, cevap gelmedi). Kanıt: `kanit/uyari-olcum.txt`, `araclar/z8_uyari_gecikmesi.py`.
- **Tekrar ayıklama:** `dropDuplicates(siparis_id, tur, olay_zamani)`; `olay_zamani` anahtarda olmak zorunda, çünkü yoksa watermark eski durumu silemez ve durum sonsuz büyür.
- **Kirli kayıt:** Eksik/boş zorunlu alan, `adet ≤ 0` ve geçersiz `tur` atılır ve sayılır (3.000.000 kayıtta 5.016 kirli, 5.944 tam tekrar).

**Tutarlılık notu (batch ile akış).** Akışta tekrar anahtarı `(siparis_id, tur, olay_zamani)`, batch'te (kitin `toplu_is.py`'si) tam satır tekrarıdır ve batch yalnızca `olay_zamani` boş olanı atar. Aynı girdide iki yöntemin sonucunu karşılaştırdık: Kafka'da 15.035 satır vardı, hem tam satır hem anahtar bazında benzersiz sayı 15.000 çıktı; üreticinin tekrarları birebir aynı satırlar olduğu için iki yöntem aynı satırları atıyor. Akışı tam satır dedup'a çevirip aynı deneyi koştuk, sonuç watermark'ın ilk batch etkisi dışında değişmedi. Bu nedenle akış kodu değiştirilmedi. Fark boş alan kurallarından kaynaklanıyor, dedup yönteminden değil; Z10 tablosunda iki hattın kuralı ayrı ayrı yazılmıştır. Kirli kayıtlı girdide bu karşılaştırma ayrıca yapılmadı.

## 8.4 Geç veri deneyi (watermark)

15.000 olay gönderildi (50 olay/s × 300 sn), kirli kayıt kapalı, başlangıç `earliest`, 1 dk'lik pencerelerde sayım.

| Watermark | Geç oranı | Sayılan | Kaçırılan | Kaçırılan % |
|---|---|---|---|---|
| 2 dk | %15 (kart) | 13.180 (aralık 13.180–13.334, aşağıya bkz.) | 1.820 | %12,13 |
| 2 dk | %30 | 11.341 | 3.659 | %24,39 |
| 2 dk | %50 | 8.920 | 6.080 | %40,53 |
| 40 dk | %15 | 15.000 | 0 | %0 |

Geç oran arttıkça kaçırılan olay düzenli artıyor; watermark gecikme üst sınırının (30 dk) üstüne çıkınca kayıp sıfıra iniyor. Üretici bazı olayları iki kez gönderir ve bunları "gönderilen"e katmaz; biz tekrarları ayıkladığımız için sayılan gönderilenin üstüne çıkmıyor. İlk denemede `latest` başlangıcı Spark hazır olmadan gelen olayları kaçırdığı için (6.000 yerine 5.150) tüm koşular `earliest` ile tekrarlandı.

**Koşular arası değişim.** 2 dk / %15 koşusunu farklı zamanlarda tekrarladığımızda sayılan toplam 13.180 ile 13.334 arasında değişti. Neden ilk veri batch'inin boyutu: Spark ilk veri batch'ini işlerken watermark henüz oluşmamıştır, bu yüzden o batch'teki geç olaylar atılmaz. Üreticinin ilk tetiğe göre başlama zamanı bu batch'in boyutunu belirler. (Bu iki kontrol koşusunda Spark üreticiden önce başlatıldığı ve ilk batch'ten sonra üretici açıldığı için `latest` başlangıcı olay kaçırmadı; 15.035 satırın tamamı Kafka'da görüldü.) İlk veri batch'i 350 olayken 13.217, 1.200 olayken 13.334 sayıldı (fark 117; kaba hesap 850 × %15 × ~%93 ≈ 119 ile uyumlu). Bu yüzden yüzdeleri tek sayı değil yaklaşık değer olarak okuyun.

Kanıt: `kanit/kontrol3-spark.txt`, `kanit/kontrol3-uretici.txt` (orijinal kodla kontrol koşusu, ilk batch 350 olay → 13.217). 13.334'lük koşu, depoya alınmayan geçici bir tam satır dedup kopyasıyla yapıldı.

## 8.5 Teslim garantisi

**Etkin tam bir kez (effectively exactly-once)**, iki parçayla:

1. **Checkpoint:** Spark Kafka'da okuduğu offset'i S3'e yazar, yeniden başlayınca oradan devam eder. Tek başına en az bir kez sağlar.
2. **Idempotent yazma:** Sonuçlar belge kimliğine göre `replace_one(upsert)` ile yazılır (`stok_durumu._id = magaza_id_urun_id`, `saatlik_ciro._id = magaza_id_pencere_baslangic`); aynı olayın tekrar işlenmesi sonucu ikinci kez değiştirmez.
3. **Üretici tekrarları:** ayrıca `dropDuplicates` ile ayıklanır.

Kayan pencere bütünlüğü: 36.000 olay gönderildi; Mongo'da `islem_sayisi` toplamı 432.000 = 36.000 × 12 (her olay 12 pencerede), kayıp ve çift sayım yok.

## 8.6 Yeniden başlatma deneyi

Ödevin istediği biçimde `--cikti s3` (append, 1 dk tumbling pencere, 2 dk watermark, `--baslangic earliest`) ile çalıştırıldı. Üretici 9.000 olay gönderdi (50 olay/s × 180 sn, geç oran 0, kirli kayıt kapalı). Üretim başladıktan yaklaşık 90 sn sonra Spark süreci `docker compose restart spark` ile öldürüldü (sert kesme), 30 sn sonra aynı komut ve aynı checkpoint ile yeniden başlatıldı. Üretici bitince Spark yeterince açık bırakıldı, sonra `z8_s3_dogrula.py` ile s3 çıktısı aynı Kafka konusundan hesaplanan referansla pencere bazında karşılaştırıldı.

| Ölçüt | Sonuç |
|---|---|
| Kafka'daki geçerli tekil olay | 9.000 |
| s3 çıktı satırı / eşleşen pencere-mağaza | 20 / 20 |
| Çift yazılmış (pencere, mağaza) | 0 |
| Referanstan farklı sayılan pencere | 0 |
| Eşleşen pencerelerde referans toplam / s3 toplam | 1.100 / 1.100 |
| Kapanmış ama s3'te olmayan (kayıp) | 0 |
| Watermark geçmemiş (kuyruk), henüz yazılmamış | 60 |

İlk pencere (üretimin ilk ~22 saniyesi, 1.100 olay) kesintiden önce birikti; watermark onu ancak üretimin ~142. saniyesinde geçtiği için s3'e yeniden başlatmadan sonra yazıldı. Yani durum checkpoint'ten geri yüklendi ve sayı referansla birebir tuttu. Yeniden başlatma sırasında Spark günlüğünde durumun checkpoint'ten okunduğunu gösteren `HDFSBackedStateStoreProvider: state for version 6 doesn't exist in loadedMaps. Reading snapshot file and delta files` uyarısı görüldü.

**Kapsam sınırı:** Kanıt yalnızca bu 20 kayıt (9.000 olayın 1.100'ü) için geçerlidir. Kalan 60 pencere, üretici bittikten sonra watermark'ı ilerletecek yeni olay gelmediği için append modunda yazılmadı; bu kayıp değil, bu modun beklenen davranışıdır. Kesinti, kontrollü `Ctrl+C` yerine sert süreç öldürme ile yapıldı.

Önceki Mongo deneyi (6.000/6.000) ek kanıt olarak duruyor. Mongo 32 sn kapatıldığında Spark süreci çöktü (yeniden deneme yok); aynı checkpoint ile yeniden başlatılınca Kafka'da 6.018 (6.000 + 18 tekrar), Mongo'da 6.000 çıktı (bölüm 11).

Kanıt: `kanit/z8-s3-dogrula.txt`, `is/z8_s3_dogrula.py`, `is/z8_s3_temizle.py`.

## 8.7 Sınırlar

- Tek broker, RF=1: broker kaybında veri kaybı riski var (bölüm 11).
- Mongo kesintisinde süreç kendiliğinden toparlanmıyor.
- `acks=all` bedeli ölçülmedi.
- `--cikti s3` yeniden başlatma kanıtı 20 pencere-mağaza kaydıyla sınırlı; 60 kuyruk penceresi append modunda yazılmadı (bölüm 8.6).
- Akış hattı ilk veri batch'inde watermark olmadığı için sayılan toplam koşular arasında birkaç yüz olay oynayabilir (bölüm 8.4).
