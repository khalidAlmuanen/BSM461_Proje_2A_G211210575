# 9. Servis deposu ve pano (Z6, Z9)

> TASLAK. Ölçümler kendi koşunuzdan alındı; "öneri" yazanlar (sıklıklar, alternatif depo yorumları) ölçülmedi, gerekçeyi kendi cümlenizle yazın.
> Yük altı ölçümü yapınca tablodaki p99 değerlerini onunla değiştirin.

## 9.1 Erişim desenleri (Z6, Adım 9 madde 1)

Hedef: senaryo kartındaki **servis sorgusu p99 ≤ 200 ms**. Sıklıklar öneridir (karttaki 120 sn uyarı süresine ve 30 sn tetikleyiciye göre seçildi).

| # | Sorgu | Kim sorguluyor | Sıklık (öneri) | Hedef | p99, Spark yazmıyorken (1000 tekrar) | p99, Spark yazarken (100 tekrar) |
|---|---|---|---|---|---|---|
| 1 | Kritik stok listesi: `kritik_mi = true`, `mevcut_stok` artan, ilk 20 | depo / operasyon panosu | 30 sn'de bir | p99 ≤ 200 ms | 2,01 ms | 1,92 ms |
| 2 | Mağaza bazında son saat net ciro (son tam pencere, tüm mağazalar) | yönetim panosu | 30 sn'de bir | p99 ≤ 200 ms | 3,76 ms | 4,48 ms |
| 3 | Tek mağaza-ürün güncel stoğu (`_id` ile) | mağaza uygulaması | sık, nokta sorgusu | p99 ≤ 200 ms | 1,53 ms | 1,97 ms |

Ölçüm koşulu (rapora aynen yaz): 1000 tekrar, tek istemci, Spark yazmıyorken, 6.157 stok belgesi ve 380 ciro belgesi (kayan pencere 1 saat / 5 dk), tek düğüm MongoDB 7.0.
Yük altı ölçüm: akış işi (200 olay/s, 36.000 olay) Mongo'ya yazarken, koleksiyon 3.135 → 4.092 stok belgesine büyürken 100 tekrarla ölçüldü; üç sorgu da sınırın en az 40 kat altında kaldı. 100 tekrarda p99 yaklaşık en yavaş birkaç ölçüme dayanır, bu yüzden sonuç gösterge niteliğinde.

## 9.2 Depo seçimi (Adım 9 madde 2)

**MongoDB 7.0.** Gerekçe erişim desenlerine dayanır:
- Üç sorgunun üçü de birkaç alan üzerinde filtre ve sıralama: bileşik indeksle (`kritik_mi + mevcut_stok`, `magaza_id + pencere_baslangic`) karşılanıyor.
- Akış işi sonuçları sürekli **güncelliyor** (aynı mağaza-ürün ve aynı pencere tekrar yazılıyor); `_id`'ye göre `replace_one(upsert)` bu güncellemeyi idempotent yapıyor. Bu, Z8'deki "etkin tam bir kez" iddiasının dayanağı.
- Belge modeli, iki farklı sonuç türünü (stok, ciro) ayrı koleksiyonlarda şema esnekliğiyle tutuyor.

Alternatifler (yorum, ölçülmedi):
- **Redis:** nokta sorguda çok hızlı ama "kritik olanları azalan sırayla listele" gibi ikincil indeksli sorgular için ek yapı gerekir; bellekte tutulur.
- **PostgreSQL:** üç sorgu da SQL'le kolay, bu ölçekte yeterli olurdu. Yatay ölçeklemek (shard) MongoDB'den zor; fark bizim veri hacminde belirleyici değil.
- **Cassandra:** yazma ağırlıklı, çok büyük ölçek için uygun; bizim koşulda (200–800 olay/s, birkaç bin belge) gereksiz karmaşıklık.

Seçimi "kitte hazırdı" ile gerekçelendirme; yukarıdaki erişim deseni maddeleri esas gerekçe.

## 9.3 Veri modeli (Adım 9 madde 3)

| Koleksiyon | `_id` | Alanlar | Neden |
|---|---|---|---|
| `stok_durumu` | `magaza_id_urun_id` | magaza_id, urun_id, baslangic, net_stok_degisimi, mevcut_stok, kritik_mi, son_olay_zamani, guncelleme_zamani | Stok `(magaza_id, urun_id)` bazında; her çift tek belge, olay geldikçe aynı belge güncellenir |
| `saatlik_ciro` | `magaza_id_pencere_baslangic` | magaza_id, pencere_baslangic, pencere_bitis, net_satis_cirosu, islem_sayisi, guncelleme_zamani | Her pencere ayrı belge: geç olay gelince yalnızca o pencere yeniden yazılır |

**Gömme yerine referans/ayrı belge:** ciro pencerelerini mağaza belgesinin içine gömseydik belge zamanla büyürdü (MongoDB belge boyutu sınırlı ve her güncellemede belgenin tamamı yeniden yazılır).
**Düzeltme (hata):** ilk sürümde stok `_id`'si yalnızca `urun_id` idi; 20 mağazanın aynı ürünü tek belgeye yazılıp birbirini eziyordu. `(magaza_id, urun_id)` olarak düzeltildi.

## 9.4 Shard / bölüm anahtarı (Adım 9 madde 4)

- **Önerim:** hashed `magaza_id` (ya da stok için hashed `magaza_id_urun_id`). 20 mağaza var; hash dağılımı yazmaları eşit yayar.
  Dikkat: Kafka ölçümünde `urun_id`'nin tek ürünü olayların %17,32'sini üretiyordu; shard anahtarı `urun_id` olsaydı bu sıcak ürün tek shard'ı doyurabilirdi.
- **Monoton artan anahtarın riski:** `pencere_baslangic` ya da zaman damgası gibi sürekli artan bir anahtar kullanılırsa tüm yeni yazmalar en yüksek aralığa, yani tek shard'a gider (sıcak shard); diğer shard'lar boşta kalır, ayrıca bölünen aralıklar hep aynı uçta büyür.
  Bizim yazma deseni de zamana bağlı (her pencere yalnızca birkaç dakika "güncel"), bu yüzden zaman tek başına shard anahtarı olmamalı; gerekirse hashed ya da `magaza_id` + zaman bileşik anahtarı kullanılır.
- Kitte shard yok (tek düğüm); bu bölüm tasarım tartışmasıdır, denenmedi.

## 9.5 Pano (Z9, Adım 12)

| Soru | Cevap |
|---|---|
| Ne gösteriyor? | Sol: kritik stok eşiğinin (20) altındaki en düşük 20 mağaza-ürün. Sağ: mağaza bazında son saat net ciro (ilk 10 mağaza). |
| Ne sıklıkla güncelleniyor? | Pano betiği `--yenile 30` ile 30 sn'de bir yeniden çiziliyor; akış işi tetikleyicisi de 30 sn. Yani ekrandaki veri en kötü ~60 sn eski olabilir (öneri hesabı, ölçülmedi). |
| Verisini nereden alıyor? | MongoDB `stok_durumu` ve `saatlik_ciro`; akış işi (Spark Structured Streaming) Kafka `satislar` konusundan okuyup yazıyor. |

Araç: Python (matplotlib) ile güncellenen grafik; Kibana kullanılmadığı için Elasticsearch'e yazmak gerekmedi.
Ekran görüntüsü: `kanit/z9_pano.png`. Veri: Üretici 9.000 olay gönderdi (50 olay/s, 180 sn, geç oran %15), akış işi kayan pencere (1 saat, 5 dk kayma) ve stok durumunu Mongo'ya yazdı, pano bu koleksiyonlardan çizildi. Sol panelde eşik (20) altında yalnızca 8 mağaza-ürün çifti çıktığı için 20 yerine 8 çubuk görünüyor; sağ panelde ilk 10 mağazanın son saat net cirosu var.

**Negatif stok nasıl okunur:** `mevcut_stok = başlangıç stoğu + net stok değişimi` ve sonuç sıfırda kırpılmıyor. Başlangıç stoğu ürün bazında `satis_baslangic_stok.csv`'den okunuyor (CSV'de olmayan ürün için varsayılan 100; her mağaza aynı başlangıçla başlıyor, bu bir varsayım); net satış başlangıç stoğunu aşan çiftler negatif görünür. Örnek: `M6-U1` başlangıç 81, net değişim −145, mevcut −64 (Mongo'da aynı değer, pano doğru çiziyor). Bu bir kod hatası değil, veriyi olduğu gibi yansıtan sonuç: bu çiftte satışlar başlangıç stoğunu ve stok girişlerini aşıyor. Toplama toplamdan oluştuğu için olayların geliş sırası sonucu değiştirmez. Kritik listede negatif değerler de gösterilir, çünkü `kritik_mi` yalnızca `mevcut_stok < eşik` bakar.

**Toplama sorgusu (yönerge: en az bir toplama sorgusu ya da pano görüntüsü):** pano görüntüsü (9.5) bunu karşılıyor.

## 9.6 Sınırlar
- Ölçümler tek istemci, boşta Spark, küçük koleksiyon (<1000 belge) koşulunda; büyük hacimde ve yük altında p99 artabilir.
- Tek düğüm MongoDB: yedeklilik yok (Z3 çoğaltma bölümüne bakınız).
- Pano zaten Mongo'daki son durumu çiziyor; geç veri gelince bir pencere sonradan değişir, pano bunu sonraki yenilemede gösterir.
