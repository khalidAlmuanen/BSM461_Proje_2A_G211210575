# Yapay Zekâ Kullanım Beyanı (Z12)

> Üye 2 bölümü yazıldı. Üye 1 ve Üye 3 kendi kullanımlarını eklesin.

**Araçlar (Üye 2):** Claude (Anthropic) ve Gemini (Google).

## Üye 2 (Akış işlem ve servis: Z3, Z6, Z8, Z9, Z11)

| Adım | YZ'nin yaptığı | Bizim yaptığımız / kontrol |
|---|---|---|
| Deney tasarımı (Z8, Z11) | Watermark, yeniden başlatma, Kafka/Mongo durdurma ve tepe yük deneylerinin adımlarını ve komutlarını önerdi | Tüm komutları kendi bilgisayarımızda çalıştırdık; hataları (checkpoint uyumsuzluğu, topic silme, süreç çökmesi) yaşadık ve çözümlerini sonuçla doğruladık |
| Doğrulama betikleri | `is/z8_s3_dogrula.py` ve `is/z8_s3_temizle.py` YZ tarafından yazıldı | Betikleri çalıştırdık, çıktıyı (çift 0, fark 0, kayıp 0) kendi gözümüzle kontrol ettik; ilk çalıştırmada çıkan hata YZ tarafından düzeltildi |
| Ölçüm kayıtları | `olcumler.csv` satırlarının ve kanıt dosyalarının biçimlendirilmesi | Sayılar bizim koşularımızdan; log'larla karşılaştırıldı |
| Rapor metni | Bölüm 6, 8, 9, 11 ve Z0 garanti tablosu taslakları YZ tarafından yazıldı | Sayıları kaynak dosyalarla ve log'larla karşılaştırdık; gerekçe cümlelerini teslimden önce kendi ifademizle yeniden yazacağız (yazıldığında bu satır güncellenecek) |
| Yorumlar | Watermark'ın ilk batch etkisi, negatif stok kararı gibi açıklamalar YZ ile tartışıldı | Açıklamaları deneyle (iki koşu karşılaştırması, `mongosh` çıktısı) destekledik; kararı biz verdik |
| Akış işi (`akis_iskelet.py`) | Kit iskeletini Üye 1 değiştirmişti; üzerine Gemini ve Claude ile projeye uyarladık (watermark, tekrar ayıklama, stok ve ciro sorguları, Mongo/S3 çıktıları) | Uyarlanan sürümü çalıştırıp ölçtük; çıktılar deney log'larında |
| Pano ve ölçüm betikleri (`servis_ve_pano.py`, `z3_carpiklik_olcumu.py`) | Betikler YZ tarafından yazıldı | Çalıştırdık, çıktıları kontrol ettik; sayılar `kanit/` log'larına bağlı |

**Ne kadarı:** Üye 2'nin betiklerinin ve rapor taslağının büyük kısmı YZ yardımıyla üretildi; deneylerin çalıştırılması, sonuçların okunması ve kararlar bize ait. Uydurma sayı yazmamak için her ölçümü bir log ya da komut çıktısına bağladık; bağlayamadığımız ölçümleri "ölçülmedi" diye işaretledik (ör. `acks=all` bedeli).

## Üye 1 `[doldurulacak]`
## Üye 3 `[doldurulacak]`
