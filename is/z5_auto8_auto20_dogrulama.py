
import argparse
import csv
import time
import statistics
from pathlib import Path

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

ap = argparse.ArgumentParser(description="Z5 AUTO+AQE shuffle=8 vs shuffle=20 dogrulama.")
ap.add_argument("--cikti-dizin", default=None, help="CSV cikti dizini (varsayilan: tarihi kanit korunur)")
args = ap.parse_args()

tarihi_dosya = Path("/kit/kanit/z5_auto8_auto20_sonuc.csv")
if args.cikti_dizin:
    dosya = Path(args.cikti_dizin) / "z5_auto8_auto20_sonuc.csv"
elif tarihi_dosya.exists():
    dosya = Path("/kit/kanit/yeniden_calistirma/z5_auto8_auto20_sonuc.csv")
    print("Tarihi kanit korundu; yeni cikti yazilacak:", dosya)
else:
    dosya = tarihi_dosya
dosya.parent.mkdir(parents=True, exist_ok=True)

spark = (
    SparkSession.builder
    .appName("Z5AutoSonKarsilastirma")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("WARN")

try:
    spark.conf.set("spark.sql.adaptive.enabled", "true")
    spark.conf.set(
        "spark.sql.adaptive.coalescePartitions.enabled", "true"
    )
    spark.conf.set(
        "spark.sql.autoBroadcastJoinThreshold", "10485760"
    )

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

    def sorgu(bolum):
        spark.conf.set("spark.sql.shuffle.partitions", str(bolum))

        return (
            olaylar.join(magazalar, "magaza_id", "inner")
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

    print("=== Z5 AUTO SON KARSILASTIRMA ===")
    print("Spark surumu:", spark.version)

    # Her iki secenegi de once isit.
    referans = None

    for bolum in [8, 20]:
        satirlar = [
            tuple(r) for r in sorgu(bolum).collect()
        ]

        if len(satirlar) != 20:
            raise RuntimeError("Magaza sayisi hatali!")

        if (
            sum(r[2] for r in satirlar) <= 0
            or sum(r[3] for r in satirlar) <= 0
            or sum(r[4] for r in satirlar) <= 0
        ):
            raise RuntimeError("Toplamlar bos!")

        if referans is None:
            referans = satirlar
        elif satirlar != referans:
            raise RuntimeError("Isinma sonuclari farkli!")

    print("Referans kontrolu: OK", flush=True)

    siralar = [8, 20, 20, 8, 8, 20]
    olcumler = []
    plan_gosterildi = set()

    for bolum in siralar:
        test = sorgu(bolum)

        baslangic = time.perf_counter()
        sonuc = [tuple(r) for r in test.collect()]
        sure = time.perf_counter() - baslangic

        if sonuc != referans:
            raise RuntimeError("Sonuc farki: AUTO" + str(bolum))

        tekrar = 1 + sum(
            1 for r in olcumler if r[0] == bolum
        )

        olcumler.append([bolum, tekrar, round(sure, 3)])

        print(
            "AUTO" + str(bolum),
            "| Tekrar:", tekrar,
            "| Sure:", round(sure, 3),
            "| Kontrol: OK",
            flush=True
        )

        # Ilk olcumden sonra fiziksel plani kaydet.
        if bolum not in plan_gosterildi:
            print(
                "\n=== AUTO" + str(bolum) +
                " FIZIKSEL PLAN ===",
                flush=True
            )
            test.explain("formatted")
            plan_gosterildi.add(bolum)

    for bolum in [8, 20]:
        sureler = [
            r[2] for r in olcumler if r[0] == bolum
        ]

        print(
            "OZET AUTO" + str(bolum),
            "| Ortalama:",
            round(statistics.mean(sureler), 3),
            "| Medyan:",
            round(statistics.median(sureler), 3),
            flush=True
        )

    with open(dosya, "w", newline="", encoding="utf-8") as f:
        yazici = csv.writer(f)
        yazici.writerow(["partition", "tekrar", "sure_s"])
        yazici.writerows(olcumler)

    print("Tum sonuclar esit.")
    print("SONUC: BASARILI", flush=True)

finally:
    spark.stop()
