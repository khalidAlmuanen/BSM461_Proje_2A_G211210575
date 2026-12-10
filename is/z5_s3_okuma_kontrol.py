
import argparse
from pyspark.sql import SparkSession, functions as F

ap = argparse.ArgumentParser(description="Z5 S3 Parquet okuma kontrolu.")
ap.add_argument("--tarih", default=None, help="Kontrol edilecek tarih (varsayilan: ilk mevcut gun)")
args = ap.parse_args()

spark = (
    SparkSession.builder
    .appName("Z5S3OkumaKontrol")
    .getOrCreate()
)

try:
    print("\n=== Z5 S3 PARQUET KONTROL ===")

    tum_veri = spark.read.parquet("s3a://islenmis/satis/")
    if args.tarih:
        hedef_tarih = args.tarih
    else:
        ilk = tum_veri.select(F.min("tarih")).first()[0]
        if ilk is None:
            raise RuntimeError("s3a://islenmis/satis/ altinda tarih bolumu bulunamadi!")
        hedef_tarih = str(ilk)

    yol = f"s3a://islenmis/satis/tarih={hedef_tarih}/"
    veri = spark.read.parquet(yol)

    print("Veri kaynagi:", yol)

    print("\nSutunlar:")
    veri.printSchema()

    print("\nIlk 5 kayit:")
    veri.select(
        "siparis_id",
        "magaza_id",
        "urun_id",
        "tur"
    ).show(5, truncate=False)

    sayi = veri.count()

    print("\nKayit sayisi:", sayi)

    if sayi > 0:
        print("SONUC: BASARILI")
    else:
        raise RuntimeError("Secilen gun icin kayit bulunamadi!")

finally:
    spark.stop()
