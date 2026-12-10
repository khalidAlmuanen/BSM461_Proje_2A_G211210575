
import argparse
import csv
import time
from pathlib import Path

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

ap = argparse.ArgumentParser(description="Z5 Batch 2: Magazalara gore iade oranlari.")
ap.add_argument("--cikti-dizin", default=None, help="CSV cikti dizini (varsayilan: tarihi kanit korunur)")
args = ap.parse_args()

spark = (
    SparkSession.builder
    .appName("Z5Batch2IadeOrani")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("ERROR")

try:
    baslangic = time.perf_counter()

    tarihi_cikti = Path("/kit/kanit/z5_batch2_iade_oranlari.csv")
    if args.cikti_dizin:
        cikti = Path(args.cikti_dizin) / "z5_batch2_iade_oranlari.csv"
    elif tarihi_cikti.exists():
        cikti = Path("/kit/kanit/yeniden_calistirma/z5_batch2_iade_oranlari.csv")
        print("Tarihi kanit korundu; yeni cikti yazilacak:", cikti)
    else:
        cikti = tarihi_cikti
    cikti.parent.mkdir(parents=True, exist_ok=True)

    # 1. S3'ten verileri oku
    olaylar = spark.read.parquet(
        "s3a://islenmis/satis/"
    )

    magazalar = (
        spark.read
        .option("header", "true")
        .option("inferSchema", "true")
        .csv("s3a://ham/boyut/satis/magazalar.csv")
    )

    print("\n=== Z5 BATCH 2 ===")

    toplam = olaylar.count()
    magaza_sayisi = magazalar.count()

    print("Toplam olay:", toplam)
    print("Magaza sayisi:", magaza_sayisi)

    if toplam <= 0:
        raise RuntimeError("Kaynak Parquet verisi bos!")

    if magaza_sayisi != 20:
        raise RuntimeError("Beklenmeyen magaza sayisi!")

    # Magaza tablosunda tekrar eden ID olmasin
    tekil_magaza = magazalar.select(
        "magaza_id"
    ).distinct().count()

    if tekil_magaza != magaza_sayisi:
        raise RuntimeError("Tekrar eden magaza ID var!")

    # 2. Satis ve iade olaylarini sec
    ilgili = olaylar.filter(
        F.col("tur").isin("satis", "iade")
    )

    ilgili_sayisi = ilgili.count()

    # 3. Eksik veya gecersiz alanlari ayir
    gecerli = ilgili.filter(
        F.col("magaza_id").isNotNull()
        & F.col("adet").isNotNull()
        & (F.col("adet") > 0)
    )

    gecerli_sayisi = gecerli.count()

    print("Satis ve iade olayi:", ilgili_sayisi)
    print("Gecersiz olay:", ilgili_sayisi - gecerli_sayisi)

    # 4. Magaza bazinda satis ve iade adedi
    ozet = (
        gecerli.groupBy("magaza_id")
        .agg(
            F.sum(
                F.when(
                    F.col("tur") == "satis",
                    F.col("adet")
                ).otherwise(0)
            ).alias("satis_adedi"),

            F.sum(
                F.when(
                    F.col("tur") == "iade",
                    F.col("adet")
                ).otherwise(0)
            ).alias("iade_adedi")
        )
    )

    # 5. Magaza tablosuyla JOIN
    birlesik = ozet.join(
        magazalar.select(
            "magaza_id", "sehir", "metrekare"
        ),
        on="magaza_id",
        how="left"
    )

    eslesmeyen = ozet.join(
        magazalar.select("magaza_id"),
        on="magaza_id",
        how="left_anti"
    ).count()

    print("Eslesmeyen magaza:", eslesmeyen)

    # 6. Iade oranini hesapla
    sonuc = birlesik.withColumn(
        "iade_orani_yuzde",
        F.when(
            F.col("satis_adedi") > 0,
            F.round(
                F.col("iade_adedi") * 100.0
                / F.col("satis_adedi"),
                3
            )
        ).otherwise(F.lit(None).cast("double"))
    )

    sonuc = sonuc.orderBy(
        F.col("iade_orani_yuzde").desc_nulls_last()
    )

    print("\n=== MAGAZA IADE ORANLARI ===")
    sonuc.show(20, truncate=False)

    satirlar = sonuc.collect()

    # 7. Sonuclari CSV olarak kaydet
    with open(
        cikti, "w", newline="", encoding="utf-8"
    ) as dosya:

        yazici = csv.writer(dosya)

        yazici.writerow([
            "magaza_id",
            "sehir",
            "metrekare",
            "satis_adedi",
            "iade_adedi",
            "iade_orani_yuzde"
        ])

        for r in satirlar:
            yazici.writerow([
                r.magaza_id,
                r.sehir,
                r.metrekare,
                r.satis_adedi,
                r.iade_adedi,
                r.iade_orani_yuzde
            ])

    sure = time.perf_counter() - baslangic

    print("\nToplam sure (s):", round(sure, 2))
    print("SONUC: BASARILI")

finally:
    spark.stop()
