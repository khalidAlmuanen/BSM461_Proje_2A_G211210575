
import csv
import time
import statistics
from pathlib import Path

from pyspark.sql import SparkSession
from pyspark.sql import functions as F


cikti = Path("/kit/kanit/z5_gercek_sorgu_kiyas.csv")

if cikti.exists():
    raise SystemExit("Sonuc dosyasi zaten var!")


spark = (
    SparkSession.builder
    .appName("Z5GercekSorguKiyas")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("ERROR")

try:
    print("\n=== Z5 GERCEK SORGU KIYAS ===")
    print("Spark surumu:", spark.version)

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

    # Butun deneylerde ayni sorgu kullanilir.
    def sorgu_hazirla(yontem, bolum):

        spark.conf.set(
            "spark.sql.shuffle.partitions", str(bolum)
        )

        if yontem == "AUTO":
            spark.conf.set(
                "spark.sql.adaptive.enabled", "true"
            )
            spark.conf.set(
                "spark.sql.autoBroadcastJoinThreshold",
                "10485760"
            )
            boyut = magazalar

        else:
            spark.conf.set(
                "spark.sql.adaptive.enabled", "false"
            )
            spark.conf.set(
                "spark.sql.autoBroadcastJoinThreshold",
                "-1"
            )

            if yontem == "BH":
                boyut = F.broadcast(magazalar)
            else:
                boyut = magazalar.hint("merge")

        birlesik = olaylar.join(
            boyut, "magaza_id", "inner"
        )

        return (
            birlesik
            .groupBy("magaza_id", "sehir")
            .agg(
                F.count("*").alias("olay_sayisi"),
                F.sum("adet").alias("adet_toplami"),
                F.sum(
                    F.when(
                        F.col("tur") == "satis", 1
                    ).otherwise(0)
                ).alias("satis_olayi")
            )
            .orderBy("magaza_id")
        )

    deneyler = {
        "BH8": ("BH", 8),
        "BH20": ("BH", 20),
        "SM8": ("SM", 8),
        "SM20": ("SM", 20),
        "AUTO": ("AUTO", 20)
    }

    # Okuma ve ilk sorgu hazirlik maliyetini ayir.
    print("Isinma sorgusu calisiyor...")

    isinma = sorgu_hazirla("BH", 8).collect()

    if len(isinma) != 20:
        raise RuntimeError("Isinma sorgusu hatali!")

    referans = [tuple(r) for r in isinma]

    if (
        sum(r[2] for r in referans) != 2811833
        or sum(r[3] for r in referans) != 8434542
        or sum(r[4] for r in referans) != 2691965
    ):
        raise RuntimeError("Referans toplamlar hatali!")

    print("Referans kontrolu: OK")

    # Sirayi degistirerek olcum yap.
    siralar = [
        ["BH8", "SM8", "BH20", "SM20", "AUTO"],
        ["AUTO", "SM20", "BH20", "SM8", "BH8"],
        ["SM8", "AUTO", "BH8", "SM20", "BH20"]
    ]

    olcumler = []

    for tekrar, sira in enumerate(siralar, start=1):

        for ad in sira:
            yontem, bolum = deneyler[ad]

            t0 = time.perf_counter()

            satirlar = sorgu_hazirla(
                yontem, bolum
            ).collect()

            sure = time.perf_counter() - t0

            sonuc = [tuple(r) for r in satirlar]

            if sonuc != referans:
                raise RuntimeError(
                    "Sonuclar farkli: " + ad
                )

            olcumler.append([
                ad, tekrar, round(sure, 3)
            ])

            print(
                ad,
                "| Tekrar:", tekrar,
                "| Sure:", round(sure, 3),
                "| Kontrol: OK",
                flush=True
            )

    print("\n=== ORTALAMA VE MEDYAN ===")

    for ad in deneyler:
        sureler = [
            r[2] for r in olcumler
            if r[0] == ad
        ]

        print(
            ad,
            "| Ortalama:",
            round(statistics.mean(sureler), 3),
            "| Medyan:",
            round(statistics.median(sureler), 3)
        )

    with open(
        cikti, "x", newline="", encoding="utf-8"
    ) as dosya:
        yazici = csv.writer(dosya)
        yazici.writerow([
            "strateji", "tekrar", "sure_s"
        ])
        yazici.writerows(olcumler)

    print("Tum sonuclar esit.")
    print("SONUC: BASARILI")

finally:
    spark.stop()
