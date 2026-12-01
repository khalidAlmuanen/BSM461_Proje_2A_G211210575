
import argparse
import time

from pyspark.sql import SparkSession
from pyspark.sql import functions as F


parser = argparse.ArgumentParser()
parser.add_argument(
    "--format",
    required=True,
    choices=["delta", "parquet"]
)
args = parser.parse_args()

KAYNAK = "s3a://islenmis/satis/"

HEDEFLER = {
    "delta": "s3a://tablolar/z7_2a_atomik_delta",
    "parquet": "s3a://islenmis/z7_2a_atomik_parquet"
}

hedef = HEDEFLER[args.format]

spark = (
    SparkSession.builder
    .appName("Z7AtomikKesinti_" + args.format)
    .getOrCreate()
)

spark.sparkContext.setLogLevel("WARN")


def yavas_kayitlar(iterator):
    # Yazma uzun sursun ki islemi durdurabilelim.
    for sira, kayit in enumerate(iterator, start=1):
        if sira % 1000 == 0:
            time.sleep(0.1)
        yield kayit


try:
    print("=== Z7 ATOMIK KESINTI ===", flush=True)
    print("Format:", args.format, flush=True)
    print("Hedef:", hedef, flush=True)

    # Mevcut tabloyu korumak icin once kontrol et.
    mevcut = (
        spark.read.format(args.format)
        .load(hedef)
    )

    sonuc = mevcut.agg(
        F.count("*").alias("sayisi"),
        F.sum("adet").alias("toplam")
    ).first()

    sayi = int(sonuc["sayisi"])
    toplam = int(sonuc["toplam"])

    print("Baslangic kayit:", sayi, flush=True)
    print("Baslangic adet:", toplam, flush=True)

    if sayi != 180372 or toplam != 1706118:
        raise RuntimeError(
            "Baslangic verisi degismis! Yazma iptal."
        )

    if args.format == "delta":
        history = spark.sql(
            "DESCRIBE HISTORY delta.`" + hedef + "`"
        )

        son_surum = history.agg(
            F.max("version").alias("v")
        ).first()["v"]

        if son_surum != 0:
            raise RuntimeError(
                "Delta surumu 0 degil! Yazma iptal."
            )

    print("BASLANGIC_KONTROLU_OK", flush=True)

    # Z5'te kullanilan buyuk veri kaynagi.
    kaynak = spark.read.parquet(KAYNAK)

    kaynak_sayi = kaynak.count()
    print("Kaynak kayit:", kaynak_sayi, flush=True)

    if kaynak_sayi != 2994056:
        raise RuntimeError("Kaynak sayisi hatali!")

    # Yavas donusum: yazma sirasinda kesinti
    # yapabilmek icin deney amaciyla eklenmistir.
    yavas = spark.createDataFrame(
        kaynak.rdd.mapPartitions(yavas_kayitlar),
        schema=kaynak.schema
    )

    print("YAZMA_BASLADI", flush=True)

    yavas.write \
        .format(args.format) \
        .mode("overwrite") \
        .save(hedef)

    print("YAZMA_BITTI", flush=True)

finally:
    spark.stop()
