# Üye 2 — Deney planı ve rapora girecek kararlar (Z3, Z6, Z8, Z9)

Sayılar bu dosyada YOKTUR: her deneyi çalıştırıp sonucu `kanit/olcumler.csv`'ye yazın.
Hepsi `docker compose exec ...` ile, kitin klasöründe çalışır. Her deneyde temiz checkpoint için `--cp` değiştirin.

## 0. Hazırlık
```
docker compose --profile servis up -d
kafka-topics.sh --bootstrap-server localhost:9092 --delete --topic satislar
kafka-topics.sh --bootstrap-server localhost:9092 --create --topic satislar --partitions 3
```
(Önce `docker compose exec kafka /opt/kafka/bin/` ön eki.) Bölüm sayısı gerekçesi: 800 olay/s × ölçtüğünüz bayt/olay (Z1: 153 bayt) = ~120 KB/s;
bölüm kapasitesinden çok tüketici paralelliği belirler. Kararı bu hesapla yazın.

## 1. Watermark deneyi (Z8, 🔴)
Spark önce, üretici sonra. Kirli kaydı kapatın ki fark sadece watermark olsun.
```
docker compose exec spark spark-submit is/akis_iskelet.py --cikti deney --watermark "2 minutes" --baslangic latest --cp _w2_g15 --sure 420
docker compose exec araclar python araclar/uretici.py --grup G211210575 --sablon satis --hiz 50 --sure 300 --kirli-orani 0
```
Sonra: `--gec-orani 0.3` (cp `_w2_g30`), ve kontrol: `--watermark "40 minutes"` (cp `_w40_g15`).
Tablo: gönderilen (üretici çıktısı) | SAYILAN_TOPLAM | kaçırılan | kaçırılan % — 2 dk/15%, 2 dk/30%, 40 dk/15%.
Not: üretici tekrarları "gönderilen"e katmaz, ama biz ayıkladığımız için sayılan ≈ gönderilen − kaçırılan olmalı.

## 2. Yeniden başlatma deneyi (Z8, 🔴)
Tumbling pencere + geniş watermark ile Mongo'ya yazın:
```
docker compose exec spark spark-submit is/akis_iskelet.py --cikti mongo --pencere "1 minute" --kayma "1 minute" --watermark "40 minutes" --baslangic latest --cp _r1
docker compose exec araclar python araclar/uretici.py --grup G211210575 --sablon satis --hiz 50 --sure 120 --kirli-orani 0
```
Üretici bitmeden Spark'ı Ctrl+C ile kesin, 30 sn sonra AYNI komutla (aynı --cp) yeniden başlatın. Sonra:
```
docker compose exec mongo mongosh bsm461_satis --quiet --eval 'db.saatlik_ciro.aggregate([{$group:{_id:null,t:{$sum:"$islem_sayisi"}}}])'
```
Toplamı üreticinin "gönderilen"i ile karşılaştırın: eksikse kayıp, fazlaysa çift sayım. Teslim garantisi cümlesi bu sonuca dayanmalı.

## 3. Z3 ölçümleri
```
docker compose exec spark spark-submit analiz/z3_carpiklik_olcumu.py 3
```
`olcumler.csv` önceki `Z3,tekrar_orani,0.23` satırını yenisiyle değiştirin (eski sayı boş `siparis_id`'li kayıtları da tekrar saymış olabilir).

## 4. Z6/Z9
```
docker compose exec araclar python analiz/servis_ve_pano.py --sorgu 1000 --yenile 30
```
Raporda erişim deseni tablosu: sorgu | kim | sıklık | hedef (≤200 ms p99) | ölçülen p99 | belge sayısı.
Veri modeli: `_id = magaza_id_urun_id` (stok), `_id = magaza_id_pencere_baslangic` (ciro). Shard anahtarı: hashed `magaza_id`;
monoton artan anahtar (zaman) tek shard'a yazma yığar.

## 5. Z11 için Üye 2 deneyleri (en az biri)
- `docker compose stop kafka` → üretici/Spark tepkisi, sonra `start`
- `--hiz 800` (tepe yük) → Spark gecikmesi (guncelleme_zamani − olay zamanı)
- `--gec-orani 0.5`

## 6. Rapora yazılacak kararlar (taslak — doğrulayın)
- **Watermark 35 dk**: 30 dk + 5 dk pay; micro-batch gecikmesi sınırdaki olayları düşürebilir. Bedel: dedup durumu ≈ olay/s × 2100 sn
  (200/s→~420 bin, 800/s→~1,7 milyon anahtar) ve S3 çıktısı en geç ~pencere+35 dk sonra kesinleşir.
- **120 sn ile sıfır kayıp çelişkisi**: Mongo (update) geçici sonuç ≤ tetik+işlem süresi; geç olay gelince aynı belge güncellenir. S3 (append) kesinleşmiş sonuç.
  Uyarı süresinin başlangıcını hoca yanıtlayınca kesinleştirin.
- **S1 pencere kullanmaz** → geç olay atılmaz; kayıp yalnızca S2 pencerelerinde ve dedup durumunda olur.
- **Tekrar ayıklama anahtarı** `(siparis_id, tur, olay_zamani)`; `siparis_id` tek başına yeterli değil.
- **Teslim garantisi**: checkpoint = en az bir kez; Mongo `replace_one(upsert)` idempotent → sonuçta etkin tam bir kez. Kafka tek broker/RF=1 olduğundan
  uçtan uca "kayıp yok" iddia edilmez (Z11).
- **Z3 PACELC (öneri)**: panolar bayat veriyi tolere eder → bölünmede A; normalde gecikme için tutarlılığı gevşetiriz → PA/EL. Gerekçeyi kendi ifadenizle yazın.
- **Stok varsayımları**: başlangıç stoğu ürün bazlı, her mağazada aynı; eşik 20 (gerekçe: ortalama günlük satışla ilişkilendirip yazın); iade stoğa eklenir (`--iade-stoga-eklenir`).
- **Üretimde**: Kafka 3 broker, RF=3, `min.insync.replicas=2`; Mongo replica set (3 üye); Spark kümesi + kalıcı checkpoint.
