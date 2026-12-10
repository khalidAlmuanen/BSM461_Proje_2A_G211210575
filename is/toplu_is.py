# -*- coding: utf-8 -*-
"""BSM 461 — Toplu Hat Giris Noktasi (Z2, Z4, Z5, Z7).

Ham JSON (S3) -> Temiz Parquet (tarih= bolumlu) -> Delta tablosu ->
Sablon 2 (satis) iki toplu sorusu (Boyut JOIN + explain(mode='formatted')) ve carpiklik kontrolu.

Calistirma:
  docker compose exec -T araclar python araclar/uretici.py --grup G211210575 --sablon satis --toplu 3000000 --gun 14
  docker compose exec -T spark spark-submit is/toplu_is.py --sablon satis
"""
import argparse
import time
from pyspark.sql import SparkSession, functions as F
from pyspark.sql.types import (
    DoubleType, IntegerType, StringType, StructField, StructType,
)

ap = argparse.ArgumentParser(description="BSM 461 toplu hat (ham -> Parquet -> Delta -> Batch sorgulari).")
ap.add_argument("--sablon", required=True, choices=["log", "satis", "iot", "haber"])
ap.add_argument("--shuffle-bolum", type=int, default=20, help="Spark shuffle bolum sayisi (Z5 karari: 20)")
ap.add_argument("--parquet-yol", default=None, help="Ozel Parquet cikti S3 yolu (varsayilan: s3a://islenmis/<sablon>/)")
ap.add_argument("--tablo-yol", default=None, help="Ozel Delta cikti S3 yolu (varsayilan: s3a://tablolar/<sablon>)")
a = ap.parse_args()

spark = (
    SparkSession.builder
    .appName(f"toplu-{a.sablon}")
    .config("spark.sql.adaptive.enabled", "true")
    .config("spark.sql.adaptive.coalescePartitions.enabled", "true")
    .config("spark.sql.shuffle.partitions", str(a.shuffle_bolum))
    .config("spark.sql.autoBroadcastJoinThreshold", "10485760")
    .getOrCreate()
)
spark.sparkContext.setLogLevel("WARN")

HAM = f"s3a://ham/{a.sablon}/"
PARQUET = a.parquet_yol or f"s3a://islenmis/{a.sablon}/"
TABLO = a.tablo_yol or f"s3a://tablolar/{a.sablon}"

SATIS_SEMA = StructType([
    StructField("olay_zamani", StringType(), True),
    StructField("siparis_id", StringType(), True),
    StructField("magaza_id", IntegerType(), True),
    StructField("urun_id", IntegerType(), True),
    StructField("adet", IntegerType(), True),
    StructField("birim_fiyat", DoubleType(), True),
    StructField("tur", StringType(), True),
])

try:
    # 1. Ham veriyi acik sema ile oku (Z2: ekstra sema cikarimi gecisini engeller)
    t0 = time.time()
    if a.sablon == "satis":
        ham = spark.read.schema(SATIS_SEMA).json(HAM)
    else:
        ham = spark.read.json(HAM)
    ham = (
        ham.withColumn("olay_zamani", F.to_timestamp("olay_zamani"))
           .withColumn("tarih", F.to_date("olay_zamani"))
    )
    print(f"ham satir: {ham.count():,}   ({time.time()-t0:.1f} s)")

    # 2. Birebir tekrarlari ve zaman damgasi bozuk kayitlari temizle (Z10)
    # Alan bazli kirli kayitlar ham kovada korunur, ilgili analiz sorgularinda filtrelenir.
    temiz = ham.dropna(subset=["olay_zamani"]).dropDuplicates()

    # 3. Tarih bolumlu Parquet olarak yaz (Z2/Z4)
    t0 = time.time()
    temiz.write.mode("overwrite").partitionBy("tarih").parquet(PARQUET)
    print(f"Parquet yazildi: {PARQUET}   ({time.time()-t0:.1f} s)")

    # 4. Delta tablosuna yaz ve surum gecmisini goster (Z7)
    temiz.write.format("delta").mode("overwrite").partitionBy("tarih").save(TABLO)
    print("Delta surumleri:")
    spark.sql(f"DESCRIBE HISTORY delta.`{TABLO}`").select("version", "timestamp", "operation").show(truncate=False)

    # 5. Sablon 2 (satis) icin iki toplu analiz sorusu (Z5)
    tablo = spark.read.format("delta").load(TABLO)
    if a.sablon == "satis":
        urunler = (
            spark.read.option("header", "true").option("inferSchema", "true")
            .csv("s3a://ham/boyut/satis/urunler.csv")
            .select(F.col("urun_id").cast("int").alias("urun_id"), "kategori")
        )
        magazalar = (
            spark.read.option("header", "true").option("inferSchema", "true")
            .csv("s3a://ham/boyut/satis/magazalar.csv")
            .select(F.col("magaza_id").cast("int").alias("magaza_id"), "sehir", "metrekare")
        )

        # Toplu Soru 1 (B1): En cok satilan urunler ve kategoriler
        satis_gecerli = tablo.filter(
            (F.col("tur") == "satis") & F.col("urun_id").isNotNull() & (F.col("adet") > 0)
        )
        b1 = (
            satis_gecerli.groupBy("urun_id")
            .agg(F.sum("adet").alias("toplam_adet"))
            .join(urunler, on="urun_id", how="left")
            .orderBy(F.desc("toplam_adet"), F.asc("urun_id"))
        )
        print("\n=== TOPLU SORU 1 (B1): EN COK SATILAN 10 URUN ===")
        b1.show(10, truncate=False)

        # Toplu Soru 2 (B2): Magaza bazinda iade oranlari (Boyut JOIN + Aggregation + Sort)
        b2 = (
            tablo.filter(
                F.col("tur").isin("satis", "iade")
                & F.col("magaza_id").isNotNull()
                & F.col("adet").isNotNull()
                & (F.col("adet") > 0)
            )
            .join(magazalar, on="magaza_id", how="inner")
            .groupBy("magaza_id", "sehir", "metrekare")
            .agg(
                F.sum(F.when(F.col("tur") == "satis", F.col("adet")).otherwise(0)).alias("satis_adedi"),
                F.sum(F.when(F.col("tur") == "iade", F.col("adet")).otherwise(0)).alias("iade_adedi"),
                F.count("*").alias("olay_sayisi"),
            )
            .withColumn("iade_orani_yuzde", F.round(F.col("iade_adedi") * 100.0 / F.col("satis_adedi"), 3))
            .orderBy(F.desc("iade_orani_yuzde"))
        )
        print("\n=== TOPLU SORU 2 (B2): FIZIKSEL PLAN (explain formatted) ===")
        b2.explain(mode="formatted")
        t0 = time.time()
        b2.show(20, truncate=False)
        print(f"B2 sorgu suresi: {time.time()-t0:.2f} s")

        # 6. Carpiklik ozeti (8 bolum)
        toplam = tablo.count()
        en_buyuk = tablo.groupBy("urun_id").count().orderBy(F.desc("count")).first()["count"]
        dagilim = (
            tablo.withColumn("_b", F.pmod(F.abs(F.hash(F.col("urun_id"))), F.lit(8)))
                 .groupBy("_b").count().collect()
        )
        sayilar = [r["count"] for r in dagilim]
        oran = max(sayilar) / (sum(sayilar) / len(sayilar)) if sayilar else 0.0
        print(f"urun_id en buyuk pay: %{100*en_buyuk/toplam:.2f} | 8 bolumde en dolu/ort: {oran:.2f}x")
    else:
        ANAHTAR = {"log": "ip", "iot": "sensor_id", "haber": "kaynak"}[a.sablon]
        sorgu = (
            tablo.filter(F.col("tarih") >= F.date_sub(F.current_date(), 3))
                 .groupBy(ANAHTAR).count()
                 .orderBy(F.desc("count"))
        )
        sorgu.explain(mode="formatted")
        sorgu.show(10, truncate=False)
finally:
    spark.stop()
