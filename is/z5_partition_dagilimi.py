
import csv
from pathlib import Path
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

cikti = Path("/kit/kanit/z5_partition_dagilimi.csv")

if cikti.exists():
    raise SystemExit("Olcum dosyasi zaten var!")

spark = (
    SparkSession.builder
    .appName("Z5PartitionDagilimi")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("ERROR")

try:
    spark.conf.set("spark.sql.adaptive.enabled", "false")
    spark.conf.set("spark.sql.shuffle.partitions", "8")

    # 1. S3'ten olaylari oku
    olaylar = spark.read.parquet(
        "s3a://islenmis/satis/"
    )

    gecerli = olaylar.filter(
        F.col("tur").isin("satis", "iade")
        & F.col("magaza_id").isNotNull()
        & F.col("adet").isNotNull()
        & (F.col("adet") > 0)
    )

    # 2. Magaza ID'ye gore 8 bolume dagit
    bolumlenmis = gecerli.repartition(8, "magaza_id")

    # 3. Her bolumdeki kayit sayisini hesapla
    dagilim = (
        bolumlenmis
        .withColumn("bolum_id", F.spark_partition_id())
        .groupBy("bolum_id")
        .count()
        .collect()
    )

    sayilar = {r["bolum_id"]: r["count"] for r in dagilim}

    toplam = sum(sayilar.values())

    if toplam != 2811833:
        raise RuntimeError("Toplam kayit sayisi hatali!")

    ortalama = toplam / 8
    en_buyuk = max(sayilar.values())
    en_kucuk = min(sayilar.get(i, 0) for i in range(8))

    print("\n=== Z5 PARTITION DAGILIMI ===")

    with open(
        cikti, "x", newline="", encoding="utf-8"
    ) as dosya:

        yazici = csv.writer(dosya)
        yazici.writerow([
            "bolum_id", "olay_sayisi", "pay_yuzde"
        ])

        for i in range(8):
            sayi = sayilar.get(i, 0)
            pay = 100 * sayi / toplam

            print(
                "Partition:", i,
                "| Olay:", sayi,
                "| Pay %:", round(pay, 2)
            )

            yazici.writerow([i, sayi, round(pay, 2)])

    print("\nToplam olay:", toplam)
    print("Partition sayisi:", 8)
    print("Ortalama:", round(ortalama, 2))
    print("Max / Ortalama:", round(en_buyuk / ortalama, 2))

    if en_kucuk > 0:
        print("Max / Min:", round(en_buyuk / en_kucuk, 2))
    else:
        print("Max / Min: Tanimsiz (bos partition var)")

    print("SONUC: BASARILI")

finally:
    spark.stop()
