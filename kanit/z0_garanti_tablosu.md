# Z0 — Garanti tablosu (son hâl, akış ve servis tarafı)

> Taslak. Akış/servis satırları (Üye 2) bu çalışmadaki ölçümlerle dolduruldu; `[Üye 1]` işaretli satırları batch/depolama sahibi teyit eder.
> Eski ilk sürüm: `kanit/mimari_taslak.md` bölüm 4.

**Kitin sadeleştirmeleri (tabloda geçerli):** tek Kafka broker (RF=1), tek MongoDB düğümü, tek S3 düğümü, Spark `local[*]`, güvenlik kapalı. Ağ bölünmesi gerçek bir ağda denenmedi; "kesinti" olarak servis durdurma ve süreç öldürme denendi.

| Ok | ① Kaç kopya? (kitte → üretimde) | ② Sıra garantisi | ③ Ağ bölünürse / bileşen çökerse | Kanıt |
|---|---|---|---|---|
| Üretici → Kafka | RF=1, 3 bölüm → üretimde RF=3, `min.insync.replicas=2`. Üretici `acks=all`, idempotent | Yalnızca bölüm içinde; anahtar `urun_id`, farklı ürünler arasında küresel sıra yok | Kafka 32 sn durdurulduğunda üretici hata aldı, yeniden denedi; 6.000 olayın 6.000'i sonuca ulaştı. RF=1 olduğu için broker diski kaybolursa veri kaybolur (denenmedi) | Bölüm 8.2, 11 |
| Kafka → Spark Streaming | Okunan offset checkpoint'te (S3, tek düğüm) → üretimde çoğaltmalı nesne deposu | Bölüm içi sıra korunur; toplamalar sıradan bağımsız tasarlandı | Spark süreci öldürülüp aynı checkpoint ile yeniden başlatılınca kayıp ve çift sayım yok (aşağıdaki iki satır). Topic silinip yeniden oluşturulursa eski checkpoint `failOnDataLoss` ile durur: topic sıfırlanınca checkpoint'i de yenile | Bölüm 8.6 |
| Spark → MongoDB | Tek `mongod` → üretimde 3 üyeli replica set, `w:majority` | Sonuç sıraya bağlı değil: `_id` ile `replace_one(upsert)` (idempotent), stok toplama sıradan bağımsız | Mongo 32 sn kapatılınca Spark süreci çöktü (yeniden deneme yok). Aynı checkpoint ile yeniden başlatınca Kafka'da 6.018 (6.000 + 18 tekrar), Mongo'da 6.000: kayıp yok, çift sayım yok. Üretimde yeniden deneme + alarm gerekir | Bölüm 11 |
| Spark → S3 Parquet (`--cikti s3`, append) | Tek S3 düğümü → üretimde çoğaltmalı nesne deposu | Pencere ancak pencere sonu + watermark geçince yazılır; yazım sırası garanti edilmez | Süreç öldürülüp aynı checkpoint ile yeniden başlatıldı: çift yazım 0, farklı sayım 0, kayıp 0 (20 pencere-mağaza kaydı, 1.100 olay). Kuyruk penceresi (60) watermark geçmediği için yazılmadı | Bölüm 8.6, `z8-s3-dogrula.txt` |
| MongoDB → Pano | Aynı düğüm | Pano her yenilemede güncel durumu okur (30 sn); en son olayın görünmesi garanti değil | Mongo erişilemezse pano "veri yok" gösterir (yaşandı); geç olay gelince bir pencere sonradan değişir. Sorgu p99: 1,92–4,48 ms (hedef ≤ 200 ms) | Bölüm 9 |
| Üretici → S3 ham `[Üye 1]` | Tek S3 düğümü, kopya yok | Dosyalar arası küresel sıra yok | `[Üye 1]` | Z2, Z4 |
| S3 ham → Spark Batch `[Üye 1]` | Tek S3 düğümü | Sıralama açıkça yapılmazsa satır sırası garanti edilmez | `[Üye 1]` | Z5 |
| Spark Batch → Parquet / Delta `[Üye 1]` | Tek S3 düğümü; Delta işlem günlüğü atomik commit | Delta sürümleri sıralı; olay işleme sırası değil | `[Üye 1]` (Z7 kesinti deneyleri) | Z7 |

## Teslim garantisi (özet)
**Etkin tam bir kez (effectively exactly-once):** checkpoint (en az bir kez) + idempotent yazma (Mongo `_id` upsert) ya da atomik dosya sink'i (S3 append). Üretici tekrarları ayrıca `dropDuplicates` ile ayıklanıyor. Geç olaylar watermark (35 dk) ile alınıyor; watermark'ı geçen olaylar atılıyor (bkz. bölüm 8.4).

## Kitte yok, üretimde gereken
- Kafka: RF=3, `min.insync.replicas=2`, birden fazla broker, diskler kalıcı.
- MongoDB: replica set, `w:majority`; Spark'ta Mongo hatasında yeniden deneme.
- S3: çoğaltmalı/dağıtık nesne deposu; checkpoint bu depoda.
- Spark: gerçek küme (kitte `local[*]`), çökmede otomatik yeniden başlatma (denetleyici).
- Ağ bölünmesi: Kafka ve Mongo'da denenmedi; CAP/PACELC tercihi Z3 bölümünde.
