# Z7 — Delta Lake: Sürümleme, Time Travel ve Atomik Yazma Deneyi

**Ders:** BSM 461 — Büyük Veriye Giriş
**Proje:** Şablon 2 — Gerçek Zamanlı Satış ve Stok Takibi
**Şube:** 2. Öğretim A (2A)
**Grup kodu:** G211210575
**Deney tarihi:** 1 Aralık 2026 (raporun hazırlanma tarihi; ayrı deneylerin kesin başlangıç saatleri loglardan doğrulanmalıdır)
**Ortam:** Windows PowerShell, Docker Desktop, Apache Spark 3.5.3 (`local[2]`), SeaweedFS (S3 uyumlu), Delta Lake ve Parquet

## 1. Amaç ve ödevde istenenler

Bu çalışmada toplu analiz sonucunu Delta Lake tablo biçiminde sakladım. Önce ilk sürümü oluşturdum, sonra yeni bir gün ekleyerek ikinci sürümü oluşturdum. `DESCRIBE HISTORY` ve `versionAsOf` ile eski ve yeni sürümleri okudum. Son olarak büyük veriyle yazma işlemini yarıda kesip Delta Lake ile normal Parquet klasörünün durumunu karşılaştırdım.

Ödev yönergesindeki **Adım 10 / Z7** için istenenler: Delta tablosuna toplu çıktı yazılması, ikinci yazma, sürüm geçmişi ve Time Travel, yazma kesintisi ile düz Parquet karşılaştırması. Sonuçlar ana raporun **5. bölümü — Depolama** içinde kullanılabilir.

## 2. Veri ve kullanılan yollar

| Kullanım | Yol |
|---|---|
| Önceden doğrulanan işlenmiş satış verisi | `s3a://islenmis/satis/` |
| Günlük toplu analiz Delta tablosu | `s3a://tablolar/z7_2a_satis_gunluk` |
| Kesinti deneyinde kullanılan Delta tablosu | `s3a://tablolar/z7_2a_atomik_delta` |
| Kesinti deneyinde kullanılan normal Parquet klasörü | `s3a://islenmis/z7_2a_atomik_parquet` |

İşlenmiş Parquet kaynağında **2.994.056** olay vardı. Z7 sürümleme deneyi için uygulanan `tur in (satis, iade)`, geçerli mağaza ve `adet > 0` kontrollerinden sonra **2.811.833** olay kullanıldı. Bu olaylar `tarih`, `magaza_id` ve `tur` alanlarına göre gruplanıp `olay_sayisi` ve `adet_toplami` olarak toplulaştırıldı. Yani aşağıdaki *olay sayıları*, Delta tablosundaki fiziksel satır sayıları değil, grupların `olay_sayisi` toplamıdır.

Veri 14 güne dağılıyordu. Son gün **2026-11-25** olarak gözlendi. İlk sürüme ilk 13 gün, ikinci yazmada son gün eklendi. Kaynak üretimi bu Z7 deneyinde yeniden çalıştırılmadı.

## 3. Delta sürümleme ve Time Travel

Kullanılan betik: `is/z7_delta_surum_kontrol.py`.

| Kontrol | Version 0 | Version 1 |
|---|---:|---:|
| İçerik | İlk 13 gün | 14 günün tamamı |
| Olay sayılarının toplamı | 2.642.345 | 2.811.833 |
| `adet_toplami` toplamı | 7.926.444 | 8.434.542 |

İkinci yazma `append` yöntemiyle yapıldı; böylece **169.488 olay** ve **508.098 adet** son güne ait toplam olarak eklendi. `DESCRIBE HISTORY` ile 0 ve 1 sürümleri görüntülendi. `spark.read.format("delta").option("versionAsOf", 0)` eski sürümü, `versionAsOf=1` yeni sürümü okumak için kullanıldı. İki sürümdeki toplamlar programdaki kontrollerle doğrulandı.

**Gözlenen sonuç:** `TIME TRAVEL: BASARILI`, `VERI KONTROLU: BASARILI`, `SONUC: BASARILI`, `Exit Code: 0`.

**Kanıt:** `kanit/z7_delta_surum_kontrol_1.log` (özellikle sürüm bilgileri ve sonuç satırları).

## 4. Yazma kesintisi deneyinin hazırlanması

Kullanılan betik: `is/z7_atomik_baslangic.py`.

Karşılaştırma için birbirinden bağımsız bir Delta tablosu ve normal Parquet klasörü hazırlandı. Her ikisine de aynı başlangıç verisi yazıldı. Deney başlangıcındaki değerler:

| Kontrol | Delta | Normal Parquet |
|---|---:|---:|
| Okunabilir satır | 180.372 | 180.372 |
| `adet` toplamı | 1.706.118 | 1.706.118 |
| İlk yazma | Başarılı | Başarılı |

Delta tablosu ilk olarak `Version 0` durumundaydı. İlk test için bu tablolardan biri diğerine göre avantajlı olacak şekilde farklı veriyle hazırlanmadı. Başlangıç sonuçları aynıydı.

**Gözlenen sonuç:** `BASLANGIC VERILERI: DOGRU`, `SONUC: BASARILI`, `Exit Code: 0`, raporlanan Spark hata örüntüsü sayısı 0.

**Kanıt:** `kanit/z7_atomik_baslangic_1.log`.

## 5. Büyük veriyle kesinti ve Delta Lake sonucu

Kullanılan yazma betiği: `is/z7_atomik_kesinti.py` (`--format delta`). Betik yaklaşık **2.994.056** kayıtlık kaynaktan okuyup deney tablosuna `overwrite` yazmayı denedi. Yazmanın sürmesi için deney amacıyla `mapPartitions` içinde belirli aralıklarla kısa bekleme uygulandı. Yazma işi ana Spark konteynerinden ayrı bir Docker konteynerinde çalıştırıldı ve `docker kill` ile durduruldu. Kafka, S3 veya ana Spark servisi durdurulmadı.

İlk kesinti denemesinde yazma başlangıcı işareti gözlendikten hemen sonra konteyner durduruldu. İkinci denemede kullanılan PowerShell komutunda `YAZMA_BASLADI` işaretinden sonra **20 saniye bekleme** adımı vardı. Loglar bu sürenin bağımsız duvar saati ölçümünü içermiyor.

**İkinci Delta kesinti denemesi — gözlenen kanıt:**

- `BASLANGIC_KONTROLU_OK`
- `Kaynak kayit: 2994056`
- `YAZMA_BASLADI`
- `YAZMA_BITTI` işareti **yok**
- Konteyner: `Running=false`, `ExitCode=137`

**Kesinti sonrası doğrulama** (`is/z7_delta_kesinti_dogrula.py`):

| Kontrol | Kesintiden sonraki sonuç |
|---|---:|
| Son Delta sürümü | 0 |
| Okunabilir satır | 180.372 |
| `adet` toplamı | 1.706.118 |
| Aktif veri dosyası | 2 |
| Fiziksel veri dosyası | 2 |
| Aktif olmayan ek Parquet dosyası | 0 |

`DELTA TABLOSU: KORUNDU` sonucu alındı. `Exit Code: 0`, raporlanan Spark hata örüntüsü sayısı 0 idi.

**Kanıtlar:** `kanit/z7_delta_kesinti.log`, `kanit/z7_delta_kesinti_dogrula_1.log`, `kanit/z7_delta_kesinti_20s.log`, `kanit/z7_delta_kesinti_dogrula_2.log`.

**Yorum:** Kesinti sonrasında Delta tablosunun onaylanmış Version 0 durumu okunabildi ve sayısal sonuçlar değişmedi. Ancak fiziksel dosya sayısı da değişmediği için kesintinin yeni veri dosyaları S3 üzerinde oluşmaya başladıktan sonra gerçekleştiğini **kanıtlamadık**. Bu gözlem, Delta'nın bu deneyde eski tablo durumunu koruduğunu gösterir; mümkün olan her hata anını test ettiğimiz anlamına gelmez.

## 6. Normal Parquet yazma kesintisi sonucu

Aynı yazma betiği `--format parquet` ile, ayrı Parquet deney klasöründe kullanıldı. PowerShell komutunda `YAZMA_BASLADI` işaretinden sonra 20 saniyelik bekleme adımı bulunuyordu. Konteyner `docker kill` ile durduruldu.

**Kesinti işaretleri:** `BASLANGIC_KONTROLU_OK`, `Kaynak kayit: 2994056`, `YAZMA_BASLADI` görüldü; `YAZMA_BITTI` görülmedi. Konteyner `Running=false`, `ExitCode=137` durumundaydı.

Kesinti sonrası kontrol betiği: `is/z7_parquet_kesinti_dogrula.py`.

| Kontrol | Sonuç |
|---|---|
| Hedef klasör | Var (`True`) |
| Normal Parquet veri dosyası | 0 |
| Geçici Parquet veri dosyası | 0 |
| Normal dosyaların toplam boyutu | 0 bayt |
| Spark okuma | Başarısız |
| Hata tipi | `AnalysisException` |
| Hata özeti | `[UNABLE_TO_INFER_SCHEMA] Unable to infer schema for Parquet` |

**Önemli ayrım:** Parquet için `0 satır` değeri okunup ölçülmedi; **0 Parquet dosyası** bulundu ve tablo **okunamadı**. Dolayısıyla doğru ifade *"Parquet deney klasöründeki veri dosyaları kayboldu ve okuma başarısız oldu"* şeklindedir.

**Kanıtlar:** `kanit/z7_parquet_kesinti.log`, `kanit/z7_parquet_kesinti_dogrula_1.log`.

## 7. Delta ve Parquet karşılaştırması

| Soru | Delta Lake | Düz Parquet klasörü |
|---|---|---|
| Başlangıçta aynı veri var mıydı? | Evet | Evet |
| Kesinti denendi mi? | Evet, iki kez | Evet, bir kez |
| 20 saniye bekleme içeren test var mı? | Evet, ikinci test | Evet |
| Kesinti sonrası önceki veri okunabildi mi? | Evet | Hayır |
| Kesinti sonrası gözlenen sürüm | Version 0 | Sürüm kaydı yok |
| Kesinti sonrası fiziksel veri dosyası | 2 | 0 |
| En önemli gözlem | Önceki onaylanmış durum korunmuş | `overwrite` kesintisinden sonra deney klasörü okunamadı |

**Neden:** Delta Lake tablo biçiminde hangi veri dosyalarının bir sürüme ait olduğu işlem günlüğündeki (`_delta_log`) commit bilgileriyle belirlenir. Düz Parquet klasöründeki `overwrite` işleminde ise eski dosyaların değiştirilmesi tek başına böyle bir Delta transaction log garantisine dayanmaz. Bu deneyde Parquet klasöründeki dosyalar kaldırıldıktan sonra yeni yazma tamamlanamadı.

**Deneyin sınırı:** İki testte de yaklaşık 3 milyon kayıtlık kaynak ve aynı yavaşlatma yaklaşımı kullanıldı. Ancak yazma motorlarının dosya oluşturma ve commit aşamaları farklıdır; `YAZMA_BASLADI` uygulama tarafından yazma çağrısından hemen önce yazılmıştır. Bu işaretin görülmesi, fiziksel dosya yazımının kesinlikle başladığını tek başına göstermez. Delta tarafında yetim dosya bulunmadı. Bu yüzden sonuç, gözlenen vaka ile sınırlandırılmalı ve evrensel bir hata toleransı iddiası olarak sunulmamalıdır.

Ayrıca tek yazıcıyla S3 uyumlu eğitim ortamında çalışıldı. Aynı tabloya birden fazla bağımsız yazarın eşzamanlı işlem yaptığı koşullar ayrıca test edilmedi.

## 8. Deney dosyaları ve tekrar üretilebilirlik

| Dosya | Görevi |
|---|---|
| `is/z7_delta_surum_kontrol.py` | Version 0 ve 1, `DESCRIBE HISTORY`, Time Travel |
| `is/z7_atomik_baslangic.py` | Delta ve Parquet başlangıç tablolarının oluşturulması |
| `is/z7_atomik_kesinti.py` | Bilerek yavaşlatılan `overwrite` ve kesinti testi |
| `is/z7_delta_kesinti_dogrula.py` | Kesinti sonrası Delta sürüm ve dosya kontrolü |
| `is/z7_parquet_kesinti_dogrula.py` | Kesinti sonrası Parquet klasörünün kontrolü |

**Çalıştırma ortamı:** Betikler Docker içindeki Spark 3.5.3 ile çalıştırıldı. `spark.executor.heartbeatInterval=60s` ve `spark.network.timeout=600s` komut satırında deneysel olarak verildi. Bu seçenekler Spark'ın önceki başlangıç hatasının kalıcı biçimde çözüldüğünü kanıtlamaz.

**Tekrar çalıştırma uyarısı:** İlk kurulum betikleri hedef klasörlerin boş olmasını bekler. Aynı S3 yollarında yeniden çalıştırılırsa kontrol amaçlı durur. Mevcut Delta veya Parquet klasörlerini silmeyin; yeni deneme için ayrı ve yeni deney yolları seçin. `docker compose down -v` kullanmayın. Ham ve işlenmiş tarihsel satış verileri üzerinde `overwrite` gerçekleştirmeyin.

**Logların tamamı:** Yerel `kanit/` klasöründe saklanır. Git'e eklemeden önce boyutları ve hassas bilgi içerip içermedikleri kontrol edilmelidir. Rapordaki bu rakamlar, konuşmada paylaşılan PowerShell çıktılarına dayanır; log dosyalarının bütün satırları ayrıca bu rapor oluşturulurken açılıp denetlenmemiştir.

## 9. Sonuç ve karar

Z7'de aynı satış verisiyle Delta tablosunun iki sürümü oluşturuldu ve Time Travel doğrulandı. Büyük veriye yönelik kesinti denemelerinde Delta'nın mevcut Version 0 verileri değişmeden okunabildi. Normal Parquet `overwrite` denemesinde ise veri dosyaları kalmadı ve Spark okuması şema çıkaramadığı için başarısız oldu.

Bu nedenle sürüm geçmişi ve kesinti sonrasında önceki tablo durumunu okuyabilme gereksinimleri için **Delta Lake'i tercih ediyorum**. Parquet dosya biçimi toplu veri saklamak için kullanışlıdır; ancak düz Parquet klasörü üzerinde yapılan bu tür yerinde `overwrite` işlemini tek başına güvenli bir tablo güncellemesi olarak değerlendirmiyorum.

**Z7 kapsamındaki kanıtlarla doğrulananlar:** iki Delta sürümü, eski sürüm okuma, iki biçimde kesinti denemesi, kesinti sonrası dosya/satır kontrolü. **Bu deneylerin kanıtlamadığı şeyler:** tüm olası hata zamanları, Delta'nın S3 üzerindeki çoklu yazar güvenliği, gerçek üretim ortamında hata toleransı ve kesilen Delta yazmasında yeni veri dosyası oluşması.
