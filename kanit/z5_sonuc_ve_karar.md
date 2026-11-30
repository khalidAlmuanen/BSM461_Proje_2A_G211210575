# BSM 461 — Z5 Toplu Analiz, Join ve Veri Dağılımı: Sonuç ve Karar

**Proje:** Şablon 2 — Gerçek Zamanlı Satış ve Stok Takibi  
**Şube:** 2A  
**Grup kodu:** G211210575  
**Deney ortamı:** Windows / Docker Desktop / Spark 3.5.3, `local[2]`, SeaweedFS S3  
**Değerlendirme tarihi:** 30.11.2026

## 1. Amaç

Bu çalışmada 14 günlük satış verisi Spark ile toplu olarak incelendi. Ürün ve kategori sonuçları, mağaza bazında iade oranları, büyük olay tablosunun küçük boyut tablolarıyla birleştirilmesi (join), mağaza anahtarındaki veri çarpıklığı (skew) ve shuffle bölümü sayısının performansa etkisi ölçüldü.

Bu belge, deneylerde **ölçülen sonuçları** ve bunlardan çıkarılan **sınırlı teknik kararları** kaydeder. Bütün sistemin üretim ortamında hatasız çalıştığı iddia edilmez.

## 2. Veri ve doğruluk kontrolleri

- S3 işlenmiş Parquet veri kaynağı: `s3a://islenmis/satis/`.
- Okunan toplam olay: **2.994.056**.
- Join/performans deneyinde geçerli satış ve iade olayları: **2.811.833**. Filtre: `tur` değeri `satis` veya `iade`, `magaza_id` ve `adet` boş değil, `adet > 0`.
- Join sonrasında 20 mağazanın sonuçları karşılaştırıldı. Doğrulanan toplamlar: **2.811.833 olay**, **8.434.542 adet**, **2.691.965 satış olayı**.
- Boyut tablosunda **20 tekil mağaza** bulundu.
- Broadcast Hash Join ve Sort Merge Join ile elde edilen sonuçlar aynı çıktı.

**Önemli:** Batch 1'deki ürün/kategori temizleme ölçütleri ve Batch 2'nin iade oranı tanımı, join performans deneyinin filtresiyle birebir aynı olmak zorunda değildir. Bu nedenle farklı ölçümlerdeki satış olayı sayıları doğrudan eşit varsayılmadı.

## 3. Batch analiz soruları

**Batch 1 — En çok satılan ürünler ve kategoriler.** `is/z5_batch1_urun_kategori.py` ile ürün/kategori analizi yapıldı. Top 10 ürün ve kategori çıktıları `kanit/z5_batch1_top10.csv` ile `kanit/z5_batch1_kategori.csv` içinde tutuldu. Bu işin kendi filtrelerine göre **2.691.916 geçerli satış olayı** ve **8.075.059 toplam satış adedi** kaydedildi.

**Batch 2 — Mağazalara göre iade oranları.** `is/z5_batch2_iade_orani.py` ile mağazalara göre toplam iade miktarı, satış miktarına oranlandı. Sonuç dosyası `kanit/z5_batch2_iade_oranlari.csv`'dir. Bu oran **adet bazında toplulaştırılmış iade/satış oranıdır**; her iadenin özgün siparişle eşleştirildiği ayrı bir hesaplama değildir.

## 4. Join karşılaştırması

Küçük `magazalar.csv` boyut tablosunu büyük satış/iade olay tablosuna bağlarken Broadcast Hash Join ve Sort Merge Join yöntemleri incelendi. `explain("formatted")` çıktılarında ilgili fiziksel planlar doğrulandı. Önceki üç tekrarlı deneyde Broadcast ortalaması **31,460 s**, Sort Merge ortalaması **47,057 s** ölçüldü. Bu deneyin sorgu yapısı daha sonraki karşılaştırmadan farklı olduğu için süreler doğrudan tek deney gibi birleştirilmedi.

Sonraki kontrollü deneyde aynı `join + groupBy + aggregation + orderBy` sorgusu, aynı geçerli veri üzerinde beş stratejiyle üçer kez çalıştırıldı:

| Strateji | Ortalama (s) | Medyan (s) |
|---|---:|---:|
| AUTO + AQE; başlangıç shuffle=20 | 8,781 | 9,387 |
| Broadcast; shuffle=8 | 9,444 | 9,026 |
| Broadcast; shuffle=20 | 10,077 | 9,238 |
| Sort Merge; shuffle=8 | 15,270 | 16,683 |
| Sort Merge; shuffle=20 | 18,754 | 18,163 |

Bu deneyde AUTO en düşük ortalamayı, Broadcast/8 ise az farkla en düşük medyanı verdi. Bu nedenle AUTO/8 ve AUTO/20 ayrıca karşılaştırıldı.

## 5. AUTO8 ve AUTO20 doğrudan karşılaştırma

Aynı sorgu kullanıldı. Her seçenek için bir ısınma sorgusu yapıldı ve üç süre ölçümü alındı. Bütün tekrarlar referans sonuçlarla eşleşti.

| Tekrar | AUTO8 (s) | AUTO20 (s) |
|---|---:|---:|
| 1 | 9,765 | 7,949 |
| 2 | 7,260 | 8,431 |
| 3 | 10,931 | 6,713 |
| **Ortalama** | **9,319** | **7,698** |
| **Medyan** | **9,765** | **7,949** |

AUTO20, bu üç tekrarlı deneyde AUTO8'e göre ortalama süreyi yaklaşık **%17,4** düşürdü. Değişen çalışma sırası, ilk ısınma ve bellek/disk önbelleği etkileri nedeniyle bu fark başka ortamlarda aynı olmak zorunda değildir.

**Fiziksel plan kanıtı:** Her iki seçeneğin `explain("formatted")` çıktısında `BroadcastHashJoin`, `AQEShuffleRead` ve `AdaptiveSparkPlan — isFinalPlan=true` görüldü. AQE, başlangıçtaki shuffle bölüm sayısını çalışma sırasında değiştirebildiğinden `shuffle.partitions=20` ifadesi her zaman 20 fiilî shuffle görevi çalıştığı anlamına gelmez.

**Son kontrol:** `Error Lines=0`, `Success=True`, CSV'de **6** ölçüm satırı. Bu kontrol, seçilmiş Spark hata ifadelerinin günlükte görülmediğini gösterir; her olası hata türünü dışlamaz.

## 6. Veri çarpıklığı ve partition deneyleri

Mağaza anahtarına göre **20 mağaza** için dağılım incelendi. En yoğun mağazalardan biri yaklaşık **301.865** olaya, en düşük mağaza yaklaşık **99.791** olaya sahipti; mağaza düzeyinde maksimum/minimum oranı yaklaşık **3,02** bulundu. `repartition(8, "magaza_id")` ölçümünde sekiz fiziksel bölüme düşen olay sayıları eşit değildi; maksimum/ortalama oranı yaklaşık **1,71** idi.

Ayrı hash dağılımı modelinde 4, 8, 12, 16, 20 ve 32 bölüm karşılaştırıldı. Daha çok bölüm kullanmak her durumda daha düzgün dağılım sağlamadı. Örneğin `magaza_id` yalnızca 20 farklı değer alabildiği ve hash çakışmaları olabildiği için bazı bölümler boş kaldı.

Önceki `repartition` performans deneyinde 20 bölümlü seçenek bazı denemelerde daha hızlıydı. **Ancak `repartition(20, "magaza_id")` ile `spark.sql.shuffle.partitions=20` aynı işlem değildir.** Son karar, gerçek join/aggregation sorgusunun ölçümüne dayandırıldı; sorguya gereksiz `repartition()` eklenmedi.

## 7. Spark başlangıç hatası ve çalışma kararlılığı

Spark 3.5.3'te bazı açılışlarda `BlockManager null re-registering with master`, Heartbeat uyarısı ve `NullPointerException` gözlendi. Spark 3.5.10 da gerçek S3 okuması sırasında aynı hatayı üretti; dolayısıyla sürüm yükseltmesi tek başına çözüm olarak doğrulanmadı.

S3 okuma ve tam veri/Join testlerinde şu **geçici çalıştırma parametreleri** denendi:

```bash
--conf spark.executor.heartbeatInterval=60s \
--conf spark.network.timeout=600s
```

Spark 3.5.3 üzerinde 180.372 satırlık S3 okuma testi üç kez ve 2.994.056 olaylık bütünleşik test bir kez, seçilmiş hata ifadeleri görülmeden tamamlandı. Bütünleşik testte 75 saniyelik beklemeden sonra yeni bir Spark işlemi de başarıyla tamamlandı. AUTO8/AUTO20 performans deneyi de bu parametrelerle başarıyla çalıştı.

**Sınır:** Heartbeat aralığını artırmak hatayı tetikleyen açılış zamanlamasından kaçınmış olabilir; **Spark Core'daki olası kök sorun giderildiği kanıtlanmadı**. Ayrıca 60/600 saniyelik ayarlar bazı arızaların algılanmasını geciktirebilir. Bu nedenle ayarlar genel `spark-defaults.conf` dosyasına otomatik olarak yazılmadı ve üretim için varsayılan öneri olarak sunulmadı.

## 8. Nihai teknik karar — bu sorgu için

Bu deney ortamında mağaza bazlı toplu `Join + Aggregation` sorgusu için aşağıdaki yapı tercih edildi:

- **Spark:** mevcut 3.5.3 sürümü korunur; 3.5.10'a zorunlu yükseltme yapılmaz.
- **Join:** Spark'ın otomatik seçimi; küçük mağaza boyutu için fiziksel planda `BroadcastHashJoin` kullanıldığı doğrulandı.
- **AQE:** açık.
- **Başlangıç shuffle partition:** **20**.
- **Elle `repartition`:** sırf bu sorgu için eklenmez.
- **Heartbeat:** 60/600 saniye parametreleri yalnızca doğrulanmış deney koşulu olarak kaydedilir; çekirdek hatanın çözüldüğü iddia edilmez.

Bu karar **Z5'te ölçülen sorgu** için geçerlidir. Akış uygulaması, Delta Lake işlemleri, diğer SQL sorguları ve üretim ortamı için ayrı doğrulama gerekir.

## 9. Kanıt dosyaları

- `kanit/z5_batch1_top10.csv`, `kanit/z5_batch1_kategori.csv`
- `kanit/z5_batch2_iade_oranlari.csv`
- `kanit/z5_skew_olcumleri.csv`
- `kanit/z5_partition_dagilimi.csv`
- `kanit/z5_partition_strateji.csv`
- `kanit/z5_gercek_sorgu_kiyas.csv` ve `kanit/z5_gercek_sorgu_kiyas_1.log`
- `kanit/z5_auto8_auto20_sonuc.csv` ve `kanit/z5_auto8_auto20_dogrulama.log`
- `kanit/z5_entegre_353_hb60_1.log`

Not: Bu dosyalar için listelenen ölçümler yerel deney çıktılarından derlenmiştir. Git deposuna gönderilmeden önce dosyaların yerelde gerçekten bulunduğu `Test-Path` ve `git status` ile kontrol edilmelidir.
