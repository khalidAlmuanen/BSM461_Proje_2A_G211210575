
import csv
import time
import statistics
from pathlib import Path

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

cikti = Path("/kit/kanit/z5_join_performans.csv")

if cikti.exists():
    raise SystemExit("Olcum dosyasi zaten var!")

spark = (
    SparkSession.builder
    .appName("Z5JoinPerformans")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("ERROR")

try:
    # Iki join icin ayni ayarlar
    spark.conf.set("spark.sql.adaptive.enabled", "false")
    spark.conf.set("spark.sql.autoBroadcastJoinThreshold", "-1")
    spark.conf.set("spark.sql.shuffle.partitions", "8")

    olaylar = (
        spark.read.parquet("s3a://islenmis/satis/")
        .filter(
            F.col("tur").isin("satis", "iade")
            & F.col("magaza_id").isNotNull()
            & F.col("adet").isNotNull()
            & (F.col("adet") > 0)
        )
        .select("magaza_id", "tur", "adet")
    )

    magazalar = (
        spark.read
        .option("header", "true")
        .option("inferSchema", "true")
        .csv("s3a://ham/boyut/satis/magazalar.csv")
        .select(
            F.col("magaza_id").cast("long").alias("magaza_id"),
            "sehir"
        )
    )

    def sorgu_hazirla(yontem):
        if yontem == "broadcast":
            birlesik = olaylar.join(
                F.broadcast(magazalar),
                on="magaza_id",
                how="inner"
            )
        else:
            birlesik = olaylar.join(
                magazalar.hint("merge"),
                on="magaza_id",
                how="inner"
            )

        return (
            birlesik.groupBy("sehir", "tur")
            .agg(
                F.count("*").alias("olay_sayisi"),
                F.sum("adet").alias("toplam_adet")
            )
            .orderBy("sehir", "tur")
        )

    sonuclar = []
    referans = None

    for tekrar in range(1, 4):
        sira = ["broadcast", "sortmerge"]

        if tekrar == 2:
            sira.reverse()

        for yontem in sira:
            baslangic = time.perf_counter()

            satirlar = sorgu_hazirla(yontem).collect()

            sure = time.perf_counter() - baslangic

            kontrol = [
                tuple(satir) for satir in satirlar
            ]

            if referans is None:
                referans = kontrol
                toplam = sum(s[2] for s in kontrol)
                # s[2], olay_sayisi sutunudur.

                if toplam != 2811833:
                    raise RuntimeError(
                        "Beklenmeyen olay sayisi!"
                    )

            elif kontrol != referans:
                raise RuntimeError(
                    "Join sonuclari farkli!"
                )

            sonuclar.append([
                yontem, tekrar, round(sure, 3)
            ])

            print(
                yontem,
                "| Tekrar:", tekrar,
                "| Sure:", round(sure, 3), "s"
            )

    with open(
        cikti, "x", newline="", encoding="utf-8"
    ) as dosya:

        yazici = csv.writer(dosya)
        yazici.writerow([
            "yontem", "tekrar", "sure_s"
        ])
        yazici.writerows(sonuclar)

    print("\n=== Z5 JOIN PERFORMANS ===")

    for yontem in ["broadcast", "sortmerge"]:
        sureler = [
            s[2] for s in sonuclar
            if s[0] == yontem
        ]

        print(
            yontem,
            "| Ortalama:", round(
                statistics.mean(sureler), 3
            ),
            "| Medyan:", round(
                statistics.median(sureler), 3
            )
        )

    print("Sorgu sonuclari ayni.")
    print("SONUC: BASARILI")

finally:
    spark.stop()