
import csv
from pathlib import Path

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

cikti = Path("/kit/kanit/z5_skew_olcumleri.csv")

if cikti.exists():
    raise SystemExit("Olcum dosyasi zaten var!")

spark = (
    SparkSession.builder
    .appName("Z5SkewKontrol")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("ERROR")

try:
    olaylar = spark.read.parquet(
        "s3a://islenmis/satis/"
    )

    gecerli = olaylar.filter(
        F.col("tur").isin("satis", "iade")
        & F.col("magaza_id").isNotNull()
        & F.col("adet").isNotNull()
        & (F.col("adet") > 0)
    )

    dagilim = (
        gecerli.groupBy("magaza_id")
        .agg(F.count("*").alias("olay_sayisi"))
        .orderBy(F.desc("olay_sayisi"))
        .collect()
    )

    toplam = sum(r.olay_sayisi for r in dagilim)
    magaza_sayisi = len(dagilim)

    if toplam != 2811833:
        raise RuntimeError("Beklenmeyen olay sayisi!")

    if magaza_sayisi != 20:
        raise RuntimeError("Beklenmeyen magaza sayisi!")

    ortalama = toplam / magaza_sayisi
    en_buyuk = dagilim[0].olay_sayisi
    en_kucuk = dagilim[-1].olay_sayisi

    print("\n=== Z5 DATA SKEW KONTROLU ===")

    with open(
        cikti, "x", newline="", encoding="utf-8"
    ) as dosya:

        yazici = csv.writer(dosya)
        yazici.writerow([
            "magaza_id", "olay_sayisi", "toplam_pay_yuzde"
        ])

        for r in dagilim:
            pay = 100 * r.olay_sayisi / toplam

            print(
                "Magaza:", r.magaza_id,
                "| Olay:", r.olay_sayisi,
                "| Pay %:", round(pay, 2)
            )

            yazici.writerow([
                r.magaza_id, r.olay_sayisi, round(pay, 2)
            ])

    print("\nToplam olay:", toplam)
    print("Magaza sayisi:", magaza_sayisi)
    print("Ortalama olay:", round(ortalama, 2))
    print("En buyuk anahtar:", en_buyuk)
    print("En kucuk anahtar:", en_kucuk)
    print("Max / Ortalama:", round(en_buyuk / ortalama, 2))
    print("Max / Min:", round(en_buyuk / en_kucuk, 2))
    print("SONUC: BASARILI")

finally:
    spark.stop()
