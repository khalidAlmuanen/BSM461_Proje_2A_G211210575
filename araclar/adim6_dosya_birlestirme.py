
import argparse
import csv
import time
from pathlib import Path

import duckdb
from ortak import s3

ap = argparse.ArgumentParser(description="Z4 gunluk kucuk Parquet dosyalarini birlestirir.")
ap.add_argument("--cikti-dizin", default=None, help="CSV cikti dizini (varsayilan: kanit korunur, yeniden_calistirma kullanilir)")
ap.add_argument("--hedef-klasor", default="z4_birlestirme/G211210575/", help="S3 islenmis alt klasoru")
args = ap.parse_args()

istemci = s3()
con = duckdb.connect()

tarihi_csv = Path("/kit/kanit/z4_birlestirme_olcumleri.csv")
if args.cikti_dizin:
    kayit_yolu = Path(args.cikti_dizin) / "z4_birlestirme_olcumleri.csv"
elif tarihi_csv.exists():
    kayit_yolu = Path("/kit/kanit/yeniden_calistirma/z4_birlestirme_olcumleri.csv")
    print("Tarihi kanit korundu; yeni olcum yazilacak:", kayit_yolu)
else:
    kayit_yolu = tarihi_csv
kayit_yolu.parent.mkdir(parents=True, exist_ok=True)
hedef_klasor = args.hedef_klasor.rstrip("/") + "/"

try:
    kontrol = istemci.list_objects_v2(
        Bucket="islenmis",
        Prefix=hedef_klasor,
        MaxKeys=1
    )

    if kontrol.get("Contents"):
        print("Hedef S3 klasorunde mevcut dosyalar var; izole klasor seciliyor.")
        hedef_klasor = f"z4_birlestirme/G211210575_tekrar_{int(time.time())}/"

    con.execute("LOAD httpfs;")

    con.execute("""
        SET s3_endpoint='s3:8333';
        SET s3_use_ssl=false;
        SET s3_url_style='path';
        SET s3_access_key_id='bsm461';
        SET s3_secret_access_key='bsm461-gizli';
        SET s3_region='us-east-1';
    """)

    con.execute("SET threads=2")

    # S3 islenmis/satis/ altindaki gercek tarih bolumlerini dinamik olarak bul
    bolum_cevap = istemci.list_objects_v2(
        Bucket="islenmis",
        Prefix="satis/tarih=",
        Delimiter="/"
    )
    tarihler = sorted(
        p["Prefix"].split("tarih=")[1].rstrip("/")
        for p in bolum_cevap.get("CommonPrefixes", [])
        if "tarih=" in p.get("Prefix", "")
    )
    if not tarihler:
        raise RuntimeError("s3://islenmis/satis/ altinda tarih= bolumu bulunamadi!")

    sonuclar = []
    baslangic = time.perf_counter()

    for tarih in tarihler:
        kaynak_prefix = f"satis/tarih={tarih}/"
        kaynak = f"s3://islenmis/{kaynak_prefix}*.parquet"

        hedef_anahtar = (
            f"{hedef_klasor}tarih={tarih}/tek.parquet"
        )
        hedef = f"s3://islenmis/{hedef_anahtar}"

        cevap = istemci.list_objects_v2(
            Bucket="islenmis",
            Prefix=kaynak_prefix
        )

        eski_dosyalar = [
            d for d in cevap.get("Contents", [])
            if d["Key"].endswith(".parquet")
        ]

        if not eski_dosyalar:
            raise RuntimeError("Parquet dosyasi bulunamadi: " + tarih)

        eski_boyut = sum(d["Size"] for d in eski_dosyalar)

        # Kayit sayisi ve toplam adedi kontrol et.
        eski_sonuc = con.execute(f"""
            SELECT COUNT(*), SUM(adet)
            FROM read_parquet('{kaynak}')
        """).fetchone()

        # 7 dosyayi bir dosyaya yaz.
        con.execute(f"""
            COPY (
                SELECT
                    olay_zamani, siparis_id, magaza_id,
                    urun_id, adet, birim_fiyat, tur
                FROM read_parquet('{kaynak}')
            )
            TO '{hedef}'
            (FORMAT PARQUET, COMPRESSION SNAPPY)
        """)

        yeni_sonuc = con.execute(f"""
            SELECT COUNT(*), SUM(adet)
            FROM read_parquet('{hedef}')
        """).fetchone()

        if eski_sonuc != yeni_sonuc:
            raise RuntimeError("Veri kontrolu basarisiz: " + tarih)

        yeni_boyut = istemci.head_object(
            Bucket="islenmis",
            Key=hedef_anahtar
        )["ContentLength"]

        sonuclar.append([
            tarih,
            len(eski_dosyalar),
            1,
            eski_sonuc[0],
            eski_boyut,
            yeni_boyut
        ])

        print(
            tarih,
            f"| Dosya: {len(eski_dosyalar)} -> 1",
            "| Kayit:", eski_sonuc[0]
        )

    with open(
        kayit_yolu, "w", newline="", encoding="utf-8"
    ) as dosya:
        yazici = csv.writer(dosya)
        yazici.writerow([
            "tarih", "once_dosya", "sonra_dosya",
            "kayit_sayisi", "once_byte", "sonra_byte"
        ])
        yazici.writerows(sonuclar)

    print("\n=== Z4 BIRLESTIRME SONUCU ===")
    print("Once dosya:", sum(s[1] for s in sonuclar))
    print("Sonra dosya:", sum(s[2] for s in sonuclar))
    print("Toplam kayit:", sum(s[3] for s in sonuclar))
    print("Sure (s):", round(time.perf_counter() - baslangic, 2))
    print("Olcumler kaydedildi.")

finally:
    con.close()
