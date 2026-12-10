# BSM 461 — Final Pre-Submission Audit & Freeze Report

**Tarih:** 2026-12-10
**Grup Kodu:** `G211210575` | **Şube:** `2A` (2. Öğretim A) | **Şablon:** 2 — Gerçek Zamanlı Satış ve Stok Takibi (`satis`)
**Çalışma Dalı (Branch):** `antigravity-final-2026`
**Resmî Teslim Tarihi:** 11 Aralık 2026, 23:59

---

## 1. Temizlik Öncesi ve Sonrası Dosya Sayıları

| Metrik | Temizlik Öncesi (`56bc2c2`) | Temizlik ve Denetim Sonrası | Fark |
|---|---:|---:|---:|
| Diskteki toplam dosya (`.git` hariç) | 176 | 174 | −4 kaldırıldı, +2 denetim belgesi |
| Git tarafından takip edilen dosya | 109 | 109 | −2 ara HTML, +2 denetim belgesi |
| Takip edilmeyen / `.gitignore` dosya | 67 | 65 | −2 `__pycache__/*.pyc` |

---

## 2. Kaldırılan Dosyalar ve Gerekçeleri (`FINAL_CLEANUP_INVENTORY.md`)

Tüm kaldırılan dosyalar silinmeden önce depo dışındaki yedek klasörüne kopyalanmıştır.

1. `araclar/__pycache__/grup.cpython-312.pyc` (8.799 B) — Python bytecode önbelleği.
2. `araclar/__pycache__/ortak.cpython-312.pyc` (1.714 B) — Python bytecode önbelleği.
3. `teslim/BSM461_Proje_2A_G211210575.html` (~1,4 MB) — `analiz/rapor_ve_sunum_uret.py` tarafından PDF üretimi sırasında oluşturulan ara build çıktısı (`.gitignore` içine `teslim/*.html` eklendi).
4. `teslim/BSM461_Proje_2A_G211210575_sunum.html` (~0,7 MB) — Sunum PDF'inin ara build çıktısı.

---

## 3. Korunan Zorunlu Dosyalar

- **Çekirdek Altyapı (20 dosya):** `docker-compose.yml`, `spark-defaults.conf`, `log4j2.properties`, `dogrula.sh`, `bin/spark-submit`, `.gitignore`, `.gitattributes`, `araclar/Dockerfile`, `araclar/Dockerfile.spark`, `araclar/{ortak,grup,senaryo,uretici,kova_kur,dogrula,arama_ornek}.py`, `araclar/s3.json`, `is/{dogrula_spark,toplu_is,akis_iskelet}.py`.
- **Z0–Z12 Deney ve Analiz Kodları (32 dosya):** Tüm `araclar/adim6_*.py` (Üye 1), `is/z5_*.py` ve `is/z7_*.py` (Üye 1), `analiz/z3_carpiklik_olcumu.py` ve `analiz/servis_ve_pano.py` (Üye 2), `is/z8_watermark_deney.py`, `analiz/z8_test_olay_uret.py`, `analiz/z8_uzlastirma.py`, `analiz/z10_grafikler.py`, `analiz/z10_veri_kalitesi.py`, `analiz/rapor_ve_sunum_uret.py`.
- **Kanıtlar (51 takip edilen + 61 yerel `.gitignore` orijinal günlük):** Tüm `kanit/` CSV, PNG, MD, TXT ve ham `.log` dosyaları eksiksiz korunmuştur.
- **Takip Edilmeyen Yerel Dosya:** `is/adim6_sayim_kontrol.py` (557 B) değiştirilmeden ve silinmeden korunmuştur.
- **Teslim PDF'leri (`teslim/`):** Yalnızca `BSM461_Proje_2A_G211210575.pdf` ve `BSM461_Proje_2A_G211210575_sunum.pdf`.

---

## 4. Z0–Z12 Doğrulama Matrisi

| Bileşen | Sorumlu Dosya(lar) | Doğrulama Yöntemi / Komut | Gerçek Ölçülen Çıktı | Durum | Kanıt |
|---|---|---|---|---|---|
| **Z0 — Mimari & Garanti** | `kanit/mimari_taslak.md`, `analiz/rapor_ve_sunum_uret.py` | Sürüm ve ok garantileri denetimi (sıfır `?`) | Kafka 4.0.0, SeaweedFS 4.48, Spark 3.5.3, Delta 3.2.1, MongoDB 7.0.48 | **PASS** | `kanit/mimari_taslak.md`, Rapor Böl. 3, Slayt 1 |
| **Z1 — Ölçek & 1.095 Gün** | `kanit/z1_olcek_raporu.md` | Python matematiksel `assert` doğrulaması | 200/800 olay/s, 153,02 B → 2,644 GB/gün, **2,895 TB** ham JSON, **0,204 TB** Parquet ZSTD, **3,099 TB** ikisi birlikte | **PASS** | `kanit/z1_olcek_raporu.md`, `kanit/olcumler.csv` |
| **Z2 — Dosya Biçimi** | `araclar/adim6_{format,kodek}_deneyi.py` | Python `assert` + `explain-1.txt` pushdown | Aynı 2.994.056 kayıt: JSONL 399,31 MiB (3,10 s) → Parquet ZSTD 28,16 MiB (0,31–0,34 s, -%92,95, 9,9×); `PushedFilters` + `ReadSchema` doğrulandı | **PASS** | `kanit/z2_format_olcumleri.csv`, `kanit/z2_kodek_olcumleri.csv`, `kanit/explain-1.txt` |
| **Z3 — Bölümleme & Tutarlılık** | `analiz/z3_carpiklik_olcumu.py`, `is/z5_partition_dagilimi.py` | Çarpıklık, tekrar ve CAP/PACELC denetimi | `urun_id` 6 bölüm: 1,69×; `magaza_id` 8 bölüm: 1,71×; 5.944 birebir tekrar; CP / PC-EC | **PASS** | `kanit/olcumler.csv`, `kanit/z5_partition_dagilimi.csv` |
| **Z4 — Nesne Deposu** | `araclar/adim6_{kucuk_dosya_kontrol,dosya_birlestirme,birlestirme_performans}.py` | Python `assert` + 5 tekrar ortalaması | 98 dosya (1,364 s) → 14 dosya (0,750 s, 1,82× hızlanma, -%85,71 dosya) | **PASS** | `kanit/z4_performans_olcumleri.csv`, `kanit/z2_z4_deney_raporu.md` |
| **Z5 — Spark Batch** | `is/z5_batch1_*.py`, `is/z5_batch2_*.py`, `is/z5_auto8_auto20_dogrulama.py`, `is/z5_explain_ve_ui.py` | Python `assert` + `explain-1.txt` + Spark UI | B1: 8.075.059 adet (U1=1.400.292); B2: %4,450 ort. iade; AUTO20=7,698 s vs AUTO8=9,319 s vs SortMerge20=18,754 s; Stage 4: 4 görev 11–12 s | **PASS** | `kanit/explain-1.txt`, `kanit/spark-ui-stages.png`, `kanit/spark-ui-task-dist.png`, `kanit/z5_*.csv` |
| **Z6 — MongoDB Servis** | `is/akis_iskelet.py`, `analiz/servis_ve_pano.py` | 1.000 canlı sorgu + `explain()` `IXSCAN` (08.12.2026) | Bileşik `_id=magaza_id_urun_id`; 1.883 stok belgesi (20 mağaza, 7 kritik) + 40 ciro; **p50=2,23 ms, p95=4,51 ms, p99=7,55 ms** (≤ 200 ms) | **PASS** | `kanit/z6_z8_z9_rapor.md`, `kanit/olcumler.csv` |
| **Z7 — Delta Lake** | `is/z7_*.py` | `DESCRIBE HISTORY`, `versionAsOf`, `docker kill` (137) | v0 (2.642.345) → v1 (2.811.833); kesintide Delta v0 (180.372) korundu, düz Parquet 0 dosya (`UNABLE_TO_INFER_SCHEMA`) | **PASS** | `kanit/z7_deney_ozeti.csv`, `kanit/z7_sonuc_ve_karar.md`, `kanit/z7_kanit_ozeti.txt` |
| **Z8 — Akış Hattı** | `is/akis_iskelet.py`, `is/z8_watermark_deney.py`, `analiz/z8_test_olay_uret.py`, `analiz/z8_uzlastirma.py` | `bsm461_keytest` + WM (%15 vs %30) + S3 uzlaştırma + S3 restart (08.12.2026) | `satislar-z8` (6p); WM 2 dk: %15→134 (%8,95) vs %30→243 (%16,22) vs 30 dk→0; kapalı pencere farkı +117 (+306.011,44 TL) / +238 (+675.784,21 TL); S3 restart 201/201 | **PASS** | `kanit/kafka_topic_satislar_z8.txt`, `kanit/z8_watermark_deney.txt`, `kanit/z8_uzlastirma_sonuc.csv`, `kanit/z8_restart_deney.txt` |
| **Z9 — Pano** | `analiz/servis_ve_pano.py` | Görsel inceleme + MongoDB kaynağı | 7 kritik mağaza-ürün (farklı mağazalar) + Top 10 ciro (M10, M3 lider) | **PASS** | `kanit/z9_pano.png` |
| **Z10 — Veri Kalitesi & Grafikler** | `analiz/z10_veri_kalitesi.py`, `analiz/z10_grafikler.py`, `kanit/kvkk_notu.md` | 3.000.000 ham satır sayımı + `assert` + 2 grafik | 5.944 birebir tekrar (%0,1981) + 5.997 kirli (%0,1999); KVKK notu + 2 Batch grafiği bulgularıyla | **PASS** | `kanit/z10_veri_kalitesi.csv`, `kanit/z10_batch1_urun_kategori.png`, `kanit/z10_batch2_iade_oranlari.png`, `kanit/kvkk_notu.md` |
| **Z11 — Kırılma (%20)** | `kanit/z11_kirilma_raporu.md` | 2 gerçek kırılma deneyi (08.12.2026) | Kafka stop: 10/10 gönderilemedi (`_MSG_TIMED_OUT`), 2 s yalnızca hizmet kurtarma, 20 saklanan mesaj; 800/s + %50 geç: 774,9/s Kafka, Spark 20,765 s lag (5.182 işlenmeyen + 2.942 WM atılan) | **PASS** | `kanit/kirilma-deneyi-kafka.log`, `kanit/kirilma-deneyi-stres.log`, `kanit/kirilma-deneyi-*-okunabilir.txt` |
| **Z12 — YZ Beyanı & Teslim** | Rapor Böl. 12–13, `README.md` | Politika, format ve şeffaflık denetimi | ChatGPT, Claude, Gemini/Antigravity dürüst beyanı; 7 insan alanı açıkça işaretli | **PASS** *(insan onayı bekliyor)* | `teslim/BSM461_Proje_2A_G211210575.pdf` |

---

## 5. End-to-End Test Durumu

- **08.12.2026 Canlı End-to-End Testleri (PASS — kanıtlı):**
  - `dogrula.py` (Kafka, S3, DuckDB, MongoDB 7.0.48) ve `dogrula_spark.py` (Spark → S3 Parquet, Delta Time Travel, Spark → Kafka): **PASS**.
  - Deterministik bileşik anahtar & tekrar testi (`bsm461_keytest`): 7 mesaj → 4 bağımsız `(magaza_id, urun_id)` belgesi (`1_1: net=-8`, `2_1: net=-5`, `1_2`, `2_2`): **PASS**.
  - `uretici.py` → Kafka `satislar-z8` (4.500 olay) → `akis_iskelet.py` → MongoDB (1.883 stok + 40 ciro, `IXSCAN`, `p99=7,55 ms`) → `z9_pano.png`: **PASS**.
  - S3 Restart (`satislar-z8-restart`): durdurma + aynı checkpoint ile yeniden başlatma → `201/201` tekil işlem (`20.010,00 TL`): **PASS**.
  - Z8 Watermark (%15 vs %30) + `z8_uzlastirma.py` kapalı pencere kesin farkı: **PASS**.
- **10.12.2026 Temizlik Sonrası Canlı Docker Yeniden Çalıştırma ve Sıfırdan Klon Testi:** **NOT VERIFIED** (bkz. Bölüm 7).

---

## 6. Bu Aşamada Tespit Edilen Gerçek Sorunlar ve Düzeltmeler

1. **`is/z8_watermark_deney.py` lag oranı hesabı:** Tüketici geride kaldığında (`islenen_girdi_mesaj < kafka_toplam_mesaj`) işlenmeyen lag ayrı hesaplanmıyordu; `islenmeyen_lag_mesaj` alanı eklendi ve `islenmeyen_lag > 0` durumunda watermark kayıp yüzdesi işlenen mesaj sayısına göre düzeltildi.
2. **SVG ve Slayt 4/9 ifade tutarlılığı:** `ham_arsiv (0 kayıp)` etiketi `temiz arşiv` olarak düzeltildi; Slayt 4'e kapalı pencere kesin farkları (`+117 / +306.011 TL` ve `+238 / +675.784 TL`) ve Slayt 6'ya hizmet kurtarma ile başarısız gönderim denemeleri ayrımı işlendi.
3. **Ara HTML ve Python önbellek temizliği:** 2 `__pycache__/*.pyc` ve 2 `teslim/*.html` ara build dosyası yedeklenip temizlendi; `.gitignore` dosyasına `teslim/*.html` eklendi.

---

## 7. Çalıştırılamayan Testler (`NOT VERIFIED`)

1. **10.12.2026 temizlik sonrası canlı Docker End-to-End tekrar koşusu:** Bu oturumda Docker Desktop motoru (`//./pipe/dockerDesktopLinuxEngine`) yanıt vermediği için canlı konteyner testi yeniden koşturulamadı (**NOT VERIFIED**). Tüm statik doğrulamalar (44 `.py` sözdizimi, AST import uyumu, 44 README yolu, 0 bozuk referans, 0 gizli anahtar, Z1–Z10 matematiksel `assert`'leri ve PDF denetimi) **PASS** olarak doğrulandı.
2. **Adım 17 sıfırdan temiz klon kurulumu (`docker compose down -v` dahil):** Mevcut Docker hacimlerini koruma kuralı gereği çalıştırılmadı (**NOT VERIFIED** — teslim öncesi başka bir grup üyesinin bilgisayarında denenmelidir).

---

## 8. Rapor ve Sunum PDF İnceleme Sonucu

- **Rapor (`teslim/BSM461_Proje_2A_G211210575.pdf`):** **PASS**
  - Toplam **18 sayfa**, Ekler hariç **16 sayfa** (sınır ≤ 25 sayfa).
  - Boş veya yarı boş (yalnızca başlık içeren) sayfa: **0** (tüm 18 sayfa programatik ve görsel olarak doğrulandı).
  - Metin, tablo, kod ve dipnot font boyutları (`pymupdf` ölçümü): **11,0 – 18,0 pt** (sıfır 11 pt altı metin/tablo karakteri; gömülü SVG etiketleri büyütülerek netleştirildi).
  - Tüm zorunlu bölümler (1–13 + Kaynakça + Ekler) doğru sırada, Z12 YZ beyanı dürüst ve 7 insan alanı açıkça işaretli.
- **Sunum (`teslim/BSM461_Proje_2A_G211210575_sunum.pdf`):** **PASS**
  - **9 slayt**, boş slayt: **0**, toplam süre tam **10:00** (`+2 dk Soru-Cevap` ayrı).
  - Slayt 1 doldurulmuş omurga şeması (görsel olarak doğrulandı; Slayt 4 ve Slayt 6 görsel olarak doğrulandı).

---

## 9. Git Durumu ve Son Yerel Commit

- **Dal:** `antigravity-final-2026` (yalnızca yerel commit; `push`, `PR`, `merge` ve `teslim` tag yapılmadı).
- **Çalışma ağacı:** `git diff --check` temiz (0 hata); yalnızca `is/adim6_sayim_kontrol.py` takip edilmeden korundu.
- **Son yerel Commit:** bu denetim dosyasını içeren yerel freeze commit'i (`git log -1` ile doğrulandı).

---

## 10. Teslim Öncesi Kalan İnsan İşlemleri (Son Tarih: 11 Aralık 2026, 23:59)

1. `analiz/rapor_ve_sunum_uret.py` içindeki 7 insan yer tutucusunu doldurun (3 üyenin **Ad Soyad** bilgileri, 3 **Katkı Beyanı imzası**, ve **`teslim` commit hash'i**).
2. Ekip onayından sonra `antigravity-final-2026` dalını `team` deposuna gönderin (`git push -u team antigravity-final-2026`), Pull Request açıp `main` dalına birleştirin.
3. `main` üzerinde `git tag teslim` ve `git push team teslim` çalıştırıp `git rev-parse teslim` çıktısını rapor kapağına yazın ve `BSM461_Proje_2A_G211210575.pdf` dosyasını yeniden üretin (üretim sonrası oluşan geçici `teslim/*.html` dosyalarını silin).
4. Bir grup üyesinin bilgisayarında `README.md` adımlarını sıfırdan doğrulayın (Adım 17).
5. İki PDF dosyasını tek üye hesabından **SABIS**'e yükleyin.

---

## 11. Yüklenecek Dosyalar Listesi

### A. SABIS'e Yüklenecekler (2 Dosya — Tek Üye Tarafından)
1. `teslim/BSM461_Proje_2A_G211210575.pdf` *(ad/soyad, imza ve `teslim` commit kimliği eklendikten sonra)*
2. `teslim/BSM461_Proje_2A_G211210575_sunum.pdf`

### B. Açık GitHub Deposunda (`BSM461_Proje_2A_G211210575`, `teslim` Etiketiyle) Bulunacaklar
- Kök dosyalar: `README.md`, `docker-compose.yml`, `spark-defaults.conf`, `log4j2.properties`, `dogrula.sh`, `bin/spark-submit`, `.gitignore`, `.gitattributes`, `FINAL_CLEANUP_INVENTORY.md`, `FINAL_PRE_SUBMISSION_AUDIT.md`.
- Kod klasörleri: `araclar/` (16 dosya), `is/` (23 dosya), `analiz/` (7 dosya).
- Kanıt klasörü: `kanit/` (51 takip edilen dosya: `ortam.png`, `senaryo.txt`, `olcumler.csv`, `explain-1.txt`, `spark-ui-stages.png`, `spark-ui-task-dist.png`, `z9_pano.png`, `z10_*.png/csv`, `kirilma-deneyi-*`, `z2/z4/z5/z7/z8` ölçüm ve raporları).
- Teslim klasörü: `teslim/BSM461_Proje_2A_G211210575.pdf` ve `teslim/BSM461_Proje_2A_G211210575_sunum.pdf`.
- **GitHub'a yüklenmeyecekler (`.gitignore` ile hariç):** `*.jsonl`, `*.parquet`, `_delta_log/`, `__pycache__/`, `teslim/*.html`, yerel `AGENTS.md` / `PROGRESS.md` / `EVIDENCE_PROTOCOL.md`, ham 3 milyon satırlık S3 verileri ve Docker hacimleri.
