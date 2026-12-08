
from pyspark.sql import SparkSession

spark = (
    SparkSession.builder
    .appName("Z5S3OkumaKontrol")
    .getOrCreate()
)

try:
    print("\n=== Z5 S3 PARQUET KONTROL ===")

    yol = "s3a://islenmis/satis/tarih=2026-11-12/"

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

    if sayi == 180372:
        print("SONUC: BASARILI")
    else:
        raise RuntimeError("Beklenmeyen kayit sayisi!")

finally:
    spark.stop()
