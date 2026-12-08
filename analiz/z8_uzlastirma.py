# -*- coding: utf-8 -*-
"""Z8 Sifir-Kayip Uzlastirma (Reconciliation) Dogrulamasi:
Watermark nedeniyle akis penceresine giremeyen gec olaylarin ham arsivden
yeniden hesaplanarak analitik ciro ve islem sonuclarina nasil geri kazandirildigini gosterir.
"""
import csv
import duckdb

con = duckdb.connect()
con.execute("LOAD httpfs;")
con.execute("""
    SET s3_endpoint='s3:8333';
    SET s3_use_ssl=false;
    SET s3_url_style='path';
    SET s3_access_key_id='bsm461';
    SET s3_secret_access_key='bsm461-gizli';
    SET s3_region='us-east-1';
""")

deneyler = [
    ("wm15_2m", "s3://islenmis/z8_deney/v2_wm15_arsiv/*.parquet", 134),
    ("wm30_2m", "s3://islenmis/z8_deney/v2_wm30_arsiv/*.parquet", 243),
]

satirlar = []
print("=== Z8 HAM ARSIV -> ANALITIK SONUC UZLASTIRMASI ===")
for ad, yol, wm_atilan in deneyler:
    # 1. Ham arsivden tekil gecerli olaylari cikar (birebir tekrarlar ayiklanir)
    # 2. Tum pencereler + magaza bazinda kesinlesmis net ciroyu yeniden hesapla
    ozet = con.execute(f"""
        WITH tekil AS (
            SELECT DISTINCT olay_zamani, siparis_id, magaza_id, urun_id, adet, birim_fiyat, tur
            FROM read_parquet('{yol}')
        ),
        sinir AS (
            SELECT MAX(olay_zamani) - INTERVAL 2 MINUTE AS wm_esik FROM tekil
        ),
        hesap AS (
            SELECT
                t.*,
                CASE WHEN tur = 'satis' THEN adet * birim_fiyat
                     WHEN tur = 'iade' THEN -adet * birim_fiyat
                     ELSE 0.0 END AS net_ciro,
                CASE WHEN t.olay_zamani < s.wm_esik THEN 1 ELSE 0 END AS gec_kaldi
            FROM tekil t CROSS JOIN sinir s
        )
        SELECT
            COUNT(*) AS toplam_tekil,
            SUM(CASE WHEN gec_kaldi = 0 THEN 1 ELSE 0 END) AS zamaninda_olay,
            SUM(CASE WHEN gec_kaldi = 1 THEN 1 ELSE 0 END) AS iki_dk_otesi_gec_olay,
            ROUND(SUM(net_ciro), 2) AS uzlastirilmis_toplam_ciro,
            ROUND(SUM(CASE WHEN gec_kaldi = 1 THEN net_ciro ELSE 0.0 END), 2) AS geri_kazanilan_gec_ciro,
            COUNT(DISTINCT date_trunc('minute', olay_zamani)) AS pencere_sayisi
        FROM hesap
    """).fetchone()

    toplam_tekil, zamaninda, gec_2dk, toplam_ciro, gec_ciro, pencere_sayisi = ozet
    print(f"\nDeney: {ad}")
    print(f"  Arsiv tekil olay           : {toplam_tekil}")
    print(f"  Akista WM tarafindan atilan: {wm_atilan} (olay zamaninda >2 dk gec kalan: {gec_2dk})")
    print(f"  Yeniden hesaplanan pencere : {pencere_sayisi}")
    print(f"  Uzlastirilmis toplam ciro  : {toplam_ciro:,.2f} TL")
    print(f"  Gec olaylardan kurtarilan  : {gec_ciro:,.2f} TL (%{100*gec_ciro/toplam_ciro:.2f})")
    satirlar.append([ad, toplam_tekil, wm_atilan, gec_2dk, pencere_sayisi, toplam_ciro, gec_ciro, round(100 * gec_ciro / toplam_ciro, 2)])

with open("/kit/kanit/z8_uzlastirma_sonuc.csv", "w", newline="", encoding="utf-8") as f:
    w = csv.writer(f)
    w.writerow(["deney", "arsiv_tekil_olay", "akis_wm_atilan", "iki_dk_otesi_gec", "pencere_sayisi", "uzlastirilmis_ciro_tl", "kurtarilan_gec_ciro_tl", "kurtarilan_pay_yuzde"])
    w.writerows(satirlar)
print("\nKaydedildi: kanit/z8_uzlastirma_sonuc.csv")
con.close()
