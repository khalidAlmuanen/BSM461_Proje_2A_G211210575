# -*- coding: utf-8 -*-
"""Z8 Uzlastirma (Reconciliation) — Gercek Akis S3 Ciktisi vs Temizlenmis Arsiv Karsilastirmasi.
Proxy (MAX-2dk) yerine dogrudan Spark Streaming'in S3'e yazdigi kapali pencere sonuclari
ile temizlenmis olay arsivi (pencere_baslangic, magaza_id) duzeyinde karsilastirilir.
Not: ham_arsiv, dropna + (adet>0, birim_fiyat>0) sonrasindaki gecerli olaylari saklar;
kirli Kafka kayitlarini degil.
"""
import argparse
import csv
from pathlib import Path
import duckdb

ap = argparse.ArgumentParser(description="Z8 gercek akis S3 ciktisi ile temizlenmis arsiv uzlastirmasi.")
ap.add_argument("--s3-kok", default="z8_deney", help="S3 islenmis alt kok klasoru (varsayilan: z8_deney)")
ap.add_argument("--wm15-akis", default=None, help="wm15 akis S3 alt yolu (varsayilan: <s3-kok>/v2_wm15_2m/)")
ap.add_argument("--wm15-arsiv", default=None, help="wm15 arsiv S3 alt yolu (varsayilan: <s3-kok>/v2_wm15_arsiv/)")
ap.add_argument("--wm30-akis", default=None, help="wm30 akis S3 alt yolu (varsayilan: <s3-kok>/v2_wm30_2m/)")
ap.add_argument("--wm30-arsiv", default=None, help="wm30 arsiv S3 alt yolu (varsayilan: <s3-kok>/v2_wm30_arsiv/)")
ap.add_argument("--cikti-dizin", default=None, help="CSV cikti dizini (varsayilan: tarihi kanit korunur)")
args = ap.parse_args()

kok = args.s3_kok.strip("/")
wm15_akis = (args.wm15_akis or f"{kok}/v2_wm15_2m").strip("/") + "/"
wm15_arsiv = (args.wm15_arsiv or f"{kok}/v2_wm15_arsiv").strip("/") + "/"
wm30_akis = (args.wm30_akis or f"{kok}/v2_wm30_2m").strip("/") + "/"
wm30_arsiv = (args.wm30_arsiv or f"{kok}/v2_wm30_arsiv").strip("/") + "/"

tarihi_csv = Path("/kit/kanit/z8_uzlastirma_sonuc.csv")
if args.cikti_dizin:
    cikti_csv = Path(args.cikti_dizin) / "z8_uzlastirma_sonuc.csv"
elif tarihi_csv.exists():
    cikti_csv = Path("/kit/kanit/yeniden_calistirma/z8_uzlastirma_sonuc.csv")
    print("Tarihi kanit korundu; yeni cikti yazilacak:", cikti_csv)
else:
    cikti_csv = tarihi_csv
cikti_csv.parent.mkdir(parents=True, exist_ok=True)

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
    ("wm15_2m", wm15_akis, wm15_arsiv, 134),
    ("wm30_2m", wm30_akis, wm30_arsiv, 243),
]

satirlar = []
print("=== Z8 GERCEK AKIS (S3) vs TEMIZLENMIS ARSIV UZLASTIRMASI ===")
for ad, s_pref, a_pref, wm_atilan in deneyler:
    s_tot = con.execute(f"""
        SELECT COUNT(*), COUNT(DISTINCT pencere_baslangic), SUM(islem_sayisi), ROUND(SUM(net_satis_cirosu), 2)
        FROM read_parquet('s3://islenmis/{s_pref}*.parquet')
    """).fetchone()

    a_tot = con.execute(f"""
        WITH tekil AS (
            SELECT DISTINCT olay_zamani, siparis_id, magaza_id, urun_id, adet, birim_fiyat, tur
            FROM read_parquet('s3://islenmis/{a_pref}*.parquet')
        ),
        w AS (
            SELECT date_trunc('minute', olay_zamani) AS pencere_baslangic, magaza_id,
                   COUNT(*) AS islem_sayisi,
                   ROUND(SUM(CASE WHEN tur='satis' THEN adet*birim_fiyat
                                  WHEN tur='iade' THEN -adet*birim_fiyat ELSE 0 END), 2) AS net_satis_cirosu
            FROM tekil GROUP BY 1, 2
        )
        SELECT COUNT(*), COUNT(DISTINCT pencere_baslangic), SUM(islem_sayisi), ROUND(SUM(net_satis_cirosu), 2)
        FROM w
    """).fetchone()

    diff = con.execute(f"""
        WITH s AS (
            SELECT pencere_baslangic, magaza_id, islem_sayisi AS s_islem, net_satis_cirosu AS s_ciro
            FROM read_parquet('s3://islenmis/{s_pref}*.parquet')
        ),
        tekil AS (
            SELECT DISTINCT olay_zamani, siparis_id, magaza_id, urun_id, adet, birim_fiyat, tur
            FROM read_parquet('s3://islenmis/{a_pref}*.parquet')
        ),
        a AS (
            SELECT date_trunc('minute', olay_zamani) AS pencere_baslangic, magaza_id,
                   COUNT(*) AS a_islem,
                   ROUND(SUM(CASE WHEN tur='satis' THEN adet*birim_fiyat
                                  WHEN tur='iade' THEN -adet*birim_fiyat ELSE 0 END), 2) AS a_ciro
            FROM tekil GROUP BY 1, 2
        ),
        kapali AS (SELECT DISTINCT pencere_baslangic FROM s)
        SELECT
            COUNT(*) AS kapali_cift,
            SUM(COALESCE(s.s_islem, 0)) AS akis_islem,
            SUM(a.a_islem) AS arsiv_kapali_islem,
            SUM(a.a_islem - COALESCE(s.s_islem, 0)) AS kapali_fark_islem,
            ROUND(SUM(COALESCE(s.s_ciro, 0)), 2) AS akis_ciro,
            ROUND(SUM(a.a_ciro), 2) AS arsiv_kapali_ciro,
            ROUND(SUM(a.a_ciro - COALESCE(s.s_ciro, 0)), 2) AS kapali_fark_ciro
        FROM a
        INNER JOIN kapali k ON a.pencere_baslangic = k.pencere_baslangic
        LEFT JOIN s ON a.pencere_baslangic = s.pencere_baslangic AND a.magaza_id = s.magaza_id
    """).fetchone()

    s_satir, s_penc, s_islem, s_ciro = s_tot
    a_satir, a_penc, a_islem, a_ciro = a_tot
    kapali_cift, akis_i, arsiv_ki, fark_i, akis_c, arsiv_kc, fark_c = diff

    print(f"\nDeney: {ad} (Spark WM atilan: {wm_atilan})")
    print(f"  Akis S3 kapali pencereler   : {s_penc} pencere | {s_satir} (pencere,magaza) | {s_islem} islem | {s_ciro:,.2f} TL")
    print(f"  Arsiv (ayni kapali pencerel): {s_penc} pencere | {kapali_cift} (pencere,magaza) | {arsiv_ki} islem | {arsiv_kc:,.2f} TL")
    print(f"  Kapali pencere kesin farki  : +{fark_i} islem | +{fark_c:,.2f} TL")
    print(f"  Arsiv tum pencereler (acik+kapali): {a_penc} pencere | {a_satir} cift | {a_islem} tekil olay | {a_ciro:,.2f} TL")

    satirlar.append([ad, wm_atilan, s_penc, s_satir, kapali_cift, akis_i, arsiv_ki, fark_i, akis_c, arsiv_kc, fark_c, a_penc, a_islem, a_ciro])

with open(cikti_csv, "w", newline="", encoding="utf-8") as f:
    w = csv.writer(f)
    w.writerow([
        "deney", "spark_wm_atilan", "kapali_pencere_sayisi", "akis_kapali_cift", "arsiv_kapali_cift",
        "akis_kapali_islem", "arsiv_kapali_islem", "kapali_fark_islem",
        "akis_kapali_ciro_tl", "arsiv_kapali_ciro_tl", "kapali_fark_ciro_tl",
        "arsiv_toplam_pencere", "arsiv_toplam_tekil_olay", "arsiv_toplam_ciro_tl"
    ])
    w.writerows(satirlar)
print("\nKaydedildi:", cikti_csv)
con.close()
