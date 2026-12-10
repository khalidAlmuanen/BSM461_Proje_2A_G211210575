
import argparse
import csv
import time
from pathlib import Path
import duckdb
from ortak import s3

ap = argparse.ArgumentParser(description="Z2 Parquet kodek karsilastirmasi (snappy, zstd, gzip).")
ap.add_argument("--cikti-dizin", default=None, help="CSV cikti dizini")
ap.add_argument("--s3-klasor", default="z2_kodek_deney/G211210575/", help="S3 islenmis alt klasoru")
args = ap.parse_args()

kaynak = "s3://islenmis/satis/*/*.parquet"
kodekler = ["snappy", "zstd", "gzip"]
s3_klasor = args.s3_klasor.rstrip("/") + "/"

tarihi_csv = Path("/kit/kanit/z2_kodek_olcumleri.csv")
if args.cikti_dizin:
    cikti_csv = Path(args.cikti_dizin) / "z2_kodek_olcumleri.csv"
elif tarihi_csv.exists():
    cikti_csv = Path("/kit/kanit/yeniden_calistirma/z2_kodek_olcumleri.csv")
    print("Tarihi kanit korundu; yeni olcum yazilacak:", cikti_csv)
else:
    cikti_csv = tarihi_csv
cikti_csv.parent.mkdir(parents=True, exist_ok=True)

istemci = s3()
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
con.execute("SET threads=2")

sonuclar = []

try:
    beklenen_sayi = con.execute(
        "SELECT COUNT(*) FROM read_parquet(?)", [kaynak]
    ).fetchone()[0]
    if beklenen_sayi <= 0:
        raise RuntimeError("Kaynak Parquet verisi bos!")

    # Eski deney dosyalarinin uzerine yazmayalim; varsa izole klasore gecelim.
    mevcut_var = False
    for kodek in kodekler:
        anahtar = f"{s3_klasor}{kodek}.parquet"
        cevap = istemci.list_objects_v2(Bucket="islenmis", Prefix=anahtar)
        if any(d["Key"] == anahtar for d in cevap.get("Contents", [])):
            mevcut_var = True
            break
    if mevcut_var:
        s3_klasor = f"z2_kodek_deney/G211210575_tekrar_{int(time.time())}/"
        print("Mevcut S3 kodek dosyalari korundu; izole klasor:", s3_klasor)

    for kodek in kodekler:
        anahtar = f"{s3_klasor}{kodek}.parquet"
        hedef = f"s3://islenmis/{anahtar}"

        print("\nKodek:", kodek)

        baslangic = time.perf_counter()

        con.execute(f"""
            COPY (
                SELECT * FROM read_parquet('{kaynak}')
            )
            TO '{hedef}'
            (FORMAT PARQUET, COMPRESSION {kodek})
        """)

        yazma_suresi = time.perf_counter() - baslangic

        boyut = istemci.head_object(
            Bucket="islenmis",
            Key=anahtar
        )["ContentLength"]

        sayi = con.execute(
            "SELECT COUNT(*) FROM read_parquet(?)",
            [hedef]
        ).fetchone()[0]

        if sayi != beklenen_sayi:
            raise RuntimeError("Kayit sayisi farkli!")

        okuma_sureleri = []
        sorgu_sonucu = None

        for tekrar in range(3):
            baslangic = time.perf_counter()

            sonuc = con.execute(f"""
                SELECT tur, COUNT(*), SUM(adet)
                FROM read_parquet('{hedef}')
                GROUP BY tur
                ORDER BY tur
            """).fetchall()

            sure = time.perf_counter() - baslangic

            if sorgu_sonucu is not None:
                if sonuc != sorgu_sonucu:
                    raise RuntimeError("Sorgu sonucu degisti!")

            sorgu_sonucu = sonuc
            okuma_sureleri.append(sure)

        ortalama = sum(okuma_sureleri) / 3

        sonuclar.append([
            kodek,
            sayi,
            boyut,
            round(boyut / 1048576, 2),
            round(yazma_suresi, 2),
            *[round(s, 2) for s in okuma_sureleri],
            round(ortalama, 2)
        ])

        print("Kayit sayisi:", sayi)
        print("Boyut (MiB):", round(boyut / 1048576, 2))
        print("Yazma (s):", round(yazma_suresi, 2))
        print("Okuma ortalama (s):", round(ortalama, 2))

    with open(cikti_csv,
              "w", newline="", encoding="utf-8") as dosya:

        yazici = csv.writer(dosya)

        yazici.writerow([
            "kodek", "kayit_sayisi", "byte", "MiB",
            "yazma_s", "okuma1_s", "okuma2_s",
            "okuma3_s", "okuma_ortalama_s"
        ])

        yazici.writerows(sonuclar)

    print("\nOlcumler kaydedildi.")

finally:
    con.close()
