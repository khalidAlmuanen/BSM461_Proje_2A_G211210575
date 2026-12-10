# BSM 461 — Final Cleanup Inventory (Phase 2)

**Tarih:** 2026-12-10  
**Dal (Branch):** `antigravity-final-2026`  
**Başlangıç Commit:** `56bc2c2`  
**Temizlik Öncesi Toplam Dosya (`.git` hariç):** 176 (109 Git-takip edilen + 67 takip edilmeyen/görmezden gelinen)

---

## 1. Dosya Sınıflandırması (A–E)

| Kategori | Açıklama | Adet | İşlem |
|---|---|---:|---|
| **A. Temel Çalıştırma Dosyaları** | `docker-compose.yml`, `spark-defaults.conf`, `log4j2.properties`, `dogrula.sh`, `bin/spark-submit`, `.gitignore`, `.gitattributes`, `araclar/Dockerfile`, `araclar/Dockerfile.spark`, `araclar/{ortak,grup,senaryo,uretici,kova_kur,dogrula,arama_ornek}.py`, `araclar/s3.json`, `is/{dogrula_spark,toplu_is,akis_iskelet}.py` | 20 | **KORUNDU** |
| **B. Z0–Z12 Deney ve Analiz Kodları** | `araclar/adim6_*.py` (6), `is/z5_*.py` (13), `is/z7_*.py` (5), `is/z8_watermark_deney.py` (1), `analiz/{z3_carpiklik_olcumu,servis_ve_pano,z8_test_olay_uret,z8_uzlastirma,z10_grafikler,z10_veri_kalitesi,rapor_ve_sunum_uret}.py` (7) | 32 | **KORUNDU** |
| **C. Kanıt ve Ölçüm Dosyaları (`kanit/`)** | 51 Git-takip edilen kanıt dosyası (`ortam.png`, `senaryo.txt`, `olcumler.csv`, `explain-1.txt`, `spark-ui-stages.png`, `spark-ui-task-dist.png`, `z9_pano.png`, `z10_*.png/csv`, `z2_*`, `z4_*`, `z5_*`, `z7_*`, `z8_*`, `kirilma-deneyi-*`, `*.md`) + 61 yerel `.gitignore` altındaki orijinal ham günlük/örnek (`adim3_ornek100.jsonl`, `z5_*.log`, `z7_*.log`) | 112 | **KORUNDU** |
| **D. Zorunlu Doküman ve Teslim PDF'leri** | `README.md`, `teslim/BSM461_Proje_2A_G211210575.pdf`, `teslim/BSM461_Proje_2A_G211210575_sunum.pdf` + yerel çalışma notları (`AGENTS.md`, `EVIDENCE_PROTOCOL.md`, `PROGRESS.md`, `is/adim6_sayim_kontrol.py`) | 7 | **KORUNDU** |
| **E. Güvenle Kaldırılabilir Önbellek / Ara Çıktılar** | Aşağıdaki tabloda listelenen 4 dosya (2 Python bytecode önbelleği + 2 ara HTML çıktı dosyası) | 4 | **YEDEKLENİP KALDIRILDI** |

---

## 2. Kaldırılan Aday Dosyalar (Kategori E — Yedekleme Sonrası)

Tüm aday dosyalar silinmeden önce depo dışına (`pre_cleanup_backup/`) yedeklenmiştir.

| # | Dosya Yolu | Boyut | Durum | Kaldırma Gerekçesi | Referans Veren Dosyalar |
|---|---|---:|---|---|---|
| 1 | `araclar/__pycache__/grup.cpython-312.pyc` | 8.799 B | Untracked (`.gitignore`) | Python derleme önbelleği; çalıştırmada otomatik yeniden üretilir | Yok |
| 2 | `araclar/__pycache__/ortak.cpython-312.pyc` | 1.714 B | Untracked (`.gitignore`) | Python derleme önbelleği; çalıştırmada otomatik yeniden üretilir | Yok |
| 3 | `teslim/BSM461_Proje_2A_G211210575.html` | ~1,4 MB | Tracked | `analiz/rapor_ve_sunum_uret.py` tarafından PDF üretimi için oluşturulan ara HTML build çıktısı; `teslim/` klasöründe yalnızca nihai SABIS PDF dosyaları tutulmalıdır | Yalnızca `analiz/rapor_ve_sunum_uret.py` (çalıştırılınca yeniden üretir) |
| 4 | `teslim/BSM461_Proje_2A_G211210575_sunum.html` | ~0,7 MB | Tracked | `analiz/rapor_ve_sunum_uret.py` tarafından sunum PDF'i için oluşturulan ara HTML build çıktısı | Yalnızca `analiz/rapor_ve_sunum_uret.py` (çalıştırılınca yeniden üretir) |

> **Önemli Koruma Kararı:** Hiçbir grup üyesinin Python betiği, orijinal deney günlüğü (`kanit/z5_*.log`, `kanit/z7_*.log`, `kanit/kirilma-deneyi-*.log`), CSV ölçümü, Spark UI/pano/grafik görseli veya takip edilmeyen `is/adim6_sayim_kontrol.py` dosyası silinmemiştir. Ayrıca `.gitignore` dosyasına `teslim/*.html` eklenerek ara HTML build dosyalarının tekrar depoya girmesi önlenmiştir.
