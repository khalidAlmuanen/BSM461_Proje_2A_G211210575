# 6. Bölümleme, çoğaltma ve tutarlılık (Z3)

> TASLAK. Sayılar bu konuşmadaki ölçümlerden alındı (kaynak sütunlarına bakın). Gerekçe cümlelerini kendi ifadenizle yeniden yazın:
> sunumda bunları siz savunacaksınız. `[...]` ile işaretli yerler grup kararıdır.

## 6.1 Bölüm anahtarı ve sıcak nokta

**Veri.** 3.000.000 olay, 2.994.984 temiz kayıt (5.016 kirli). En büyük anahtar payları: `urun_id` %17,32, `magaza_id` %10,73
(kaynak: `analiz/z3_carpiklik_olcumu.py`). Yani verimizde sıcak nokta var: tek bir ürün olayların beşte birine yakınını üretiyor.

**Yöntem.** Konu 3 bölümlü. Aynı grup koduyla üretici deterministik olduğundan iki koşuda aynı 48.000 olay (+103 üretici tekrarı) gitti;
tek fark Kafka anahtarı. Hız 800 olay/s (kart tepe yükü), süre 60 sn. Ölçüt: en dolu bölüm ÷ ortalama.
Ayrıca 3 milyon olay üzerinde Spark hash'iyle simülasyon yapıldı (Kafka murmur2 kullanır, sayılar birebir tutmaz).

**Sonuçlar.**

| Anahtar | Simülasyon (3 M olay) | Gerçek Kafka (48.103 olay) | Bölüm sayıları (gerçek) |
|---|---|---|---|
| `urun_id` (şu anki) | 1,591 | **1,232** | 12.296 / 19.756 / 16.051 |
| `magaza_id` | 1,285 | ölçülmedi | |
| `magaza_id` + `urun_id` | 1,048 | **1,073** | 17.201 / 13.712 / 17.190 |
| `urun_id` + tuz (4) | 1,193 | ölçülmedi | |

Gerçek Kafka'da bileşik anahtar en dolu bölümü 19.756'dan 17.201 olaya indirdi (−%12,9); oran 1,232 → 1,073.

**Yorum.**
- Bileşik anahtar sıcak noktayı azaltıyor ama 1,0'a inmiyor (bölüm 1 ortalamanın %14,5 altında). Nedeni ölçülmedi; olası açıklama: az sayıda
  sıcak (mağaza, ürün) çifti ve yalnızca 3 bölüm olması.
- Simülasyon `urun_id` çarpıklığını gerçekten fazla gösterdi (1,591 − 1,232). Karar için gerçek Kafka ölçümünü esas alıyoruz; simülasyon yöntemin sınırını gösteriyor.
- Bu ölçekte (800 olay/s, 3 bölüm) 1,23'lük çarpıklığın darboğaz olduğunu ölçmedik. Fayda, yük ya da bölüm sayısı büyüdükçe belirginleşir (genel değerlendirme, ölçüm değil).
- Tuzlama simülasyonda 1,193 verdi ve gerçek Kafka'da denenmedi. Bileşik anahtar hem daha dengeli (1,048) hem iş mantığına uygun (stok zaten `(magaza_id, urun_id)` bazında hesaplanıyor); tuzlama ise aynı ürünü 4 anahtara bölüp okumayı karmaşıklaştırır.

**Bedel.** Bileşik anahtarla aynı ürünün farklı mağazalardaki olayları farklı bölümlere gidebilir: ürün bazında sıra garantisi kalkar.
Stok ve ciro toplamları değişmeli olduğu için sonuç etkilenmez; tekrar ayıklama anahtarı (`siparis_id, tur, olay_zamani`) bölüme bağlı değildir.
Akış işi Kafka anahtarını okumaz, yalnızca `value` alanını kullanır.

**Karar.** `[Grup kararı:]` Üretimde `magaza_id_urun_id` bileşik anahtarını öneriyoruz. Akış deneyleri (Z8) kitin varsayılanı `urun_id` ile yapıldı;
bu deneylerin sonucunun anahtardan bağımsız olması beklenir ama bileşik anahtarla ayrıca denenmedi.
Bileşik anahtarlı üretici `araclar/uretici_bilesik.py` olarak depoda (kitin `uretici.py`'sinden tek satır farklı: Kafka anahtarı).

## 6.2 Çoğaltma düzeni

| Bileşen | Kitte | Üretimde (öneri) | Neden |
|---|---|---|---|
| Kafka 4.0.0 (KRaft) | 1 düğüm, RF=1, `KAFKA_*_REPLICATION_FACTOR: 1`, txn log min ISR 1 (`docker-compose.yml`) | 3 broker, RF=3, `min.insync.replicas=2`, `acks=all`, 3 üyeli controller kurulu | Kartta "hiçbir olay kaybolmamalı": tek broker kaybı veri kaybettirmemeli |
| MongoDB 7.0 | tek düğüm, replica set yok | 3 üyeli replica set, yazma `w:majority` | Servis deposu çökünce pano ve sorgular durmasın; onaylanmış yazma kaybolmasın |
| S3 (SeaweedFS 4.48) | tek düğüm | çoklu volume sunucusu, ≥3 kopya ya da erasure coding | 1095 gün ham veri saklama; disk kaybı veriyi yok etmemeli |
| Spark 3.5.3 | tek kapsayıcı | küme yöneticili Spark (ör. YARN/K8s) | İşçi düğüm kaybında iş yeniden planlanabilsin |
| Spark checkpoint | S3'te, tek kopya | çoğaltılmış nesne deposunda | Checkpoint kaybolursa teslim garantisi bozulur (aynı offset'ten devam edilemez) |

Kitte hiçbir bileşen çoğaltılmadığı için bu bölüm bir **sadeleştirme tartışmasıdır**; çoğaltma kayıp ve bölünme davranışları kitte denenemedi.

## 6.3 Tutarlılık: CAP ve PACELC

> Aşağıdaki sınıflandırma bir taslaktır; kitte tek düğüm olduğu için ağ bölünmesi oluşmaz, seçim tasarım niyetini anlatır, deneyle gösterilmemiştir.

- **Yazma / alım yolu (Kafka):** Kart "hiçbir olay sayım dışı kalmamalı" dediği için bölünmede **tutarlılığı (C)** seçeriz:
  `acks=all` ve `min.insync.replicas=2` ile yeterli kopya yoksa üretici yazamaz, yani kullanılabilirlikten vazgeçeriz. Bölünme yokken de
  `acks=all` gecikmeyi tutarlılık için feda eder (**PC/EC**). Üretici varsayılanı kitte `acks=all`, idempotent açık; bedeli (`--acks 1` ile fark) `[ölçüldü / ölçülmedi]`.
- **Servis / pano okuma yolu (MongoDB):** Bayat stok birkaç saniye tolere edilebilir (uyarı süresi 120 sn, servis sorgusu p99 ≤ 200 ms).
  İkincil düğümden okunursa bölünmede kullanılabilirlik (A) ve normalde düşük gecikme (L) seçilmiş olur (**PA/EL**).
  MongoDB varsayılanı birincil düğümden okumadır; ikincil okuma bilinçli bir ayardır `[grup kararı]`.
- **Sistem sınıfı:** Veri kaybı şartı belirleyici olduğundan alım hattı **PC/EC**, pano okuma yolu **PA/EL**.

## 6.4 İdempotentlik: aynı olay iki kez gelirse

| Ölçüm | Sonuç | Kaynak |
|---|---|---|
| Toplu veride birebir aynı satır | 5.944 (%0,198), üretici bildirimiyle aynı | `z3_carpiklik_olcumu.py` |
| Temiz kayıtlarda anahtar tekrarı | 5.935 | aynı betik |
| Akış, watermark 40 dk, %15 geç | Kafka'da 15.035 olay, gönderilen 15.000, **sayılan 15.000** | Z8 koşu 3 |
| Yeniden başlatma (kesme + aynı checkpoint) | gönderilen 6.000, sayılan 6.000 | Z8 yeniden başlatma |

- Tekrar ayıklama anahtarı `(siparis_id, tur, olay_zamani)`. `siparis_id` tek başına yetmez: üretici her çalıştırmada sayacı yeniden başlatıyor
  ve farklı çalıştırmaların gerçek olayları yanlışlıkla tekrar sayılırdı. `olay_zamani` anahtarda olduğu için watermark eski durumu temizleyebilir.
- Ayıklanmasaydı akış sayımı yaklaşık 15.035 çıkardı (beklenti, denenmedi).
- Mongo yazımı `_id`'ye göre `replace_one(upsert)`: batch yeniden çalışsa da sonuç değişmez. Checkpoint "en az bir kez", upsert idempotent; birlikte etkin tam bir kez.
- Kirli kayıtlar (5.016: eksik/boş zorunlu alan, `birim_fiyat` hariç) atılır ve sayılır; boş `siparis_id`'li kayıtların tekrar sayılmaması için tekrar sayımından önce ayrılır.
  (Eski 6.934 ölçümü bu yüzden 990 fazlaydı.)

## 6.5 Sınırlar

- Gerçek Kafka ölçümü tek koşu, 3 bölüm, 48.103 olay; aynı grup kodu deterministik olduğundan tekrar aynı sonucu verir.
- Simülasyon ve gerçek Kafka farklı hash kullanır; ikisi ayrı verildi.
- Kitte tek düğüm olduğu için ağ bölünmesi, broker kaybı altında sıra ve kopya davranışı denenmedi (Z11 ile ilişkili).
