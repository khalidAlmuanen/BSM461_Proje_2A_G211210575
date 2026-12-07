# -*- coding: utf-8 -*-
"""Z5: Nihai Batch sorgusu icin explain-1.txt uretir ve Spark UI (4040) goruntusu icin kisa sure bekler."""
import io
import time
from contextlib import redirect_stdout
from pyspark.sql import SparkSession, functions as F

spark = (SparkSession.builder
         .appName("Z5-Batch-Explain-ve-SparkUI")
         .config("spark.sql.adaptive.enabled", "true")
         .config("spark.sql.adaptive.coalescePartitions.enabled", "true")
         .config("spark.sql.shuffle.partitions", "20")
         .config("spark.sql.autoBroadcastJoinThreshold", "10485760")
         .getOrCreate())
spark.sparkContext.setLogLevel("WARN")

try:
    olaylar = (spark.read.parquet("s3a://islenmis/satis/")
               .filter(F.col("tur").isin("satis", "iade")
                       & F.col("magaza_id").isNotNull()
                       & F.col("adet").isNotNull()
                       & (F.col("adet") > 0))
               .select("magaza_id", "tur", "adet"))

    magazalar = (spark.read.option("header", "true").option("inferSchema", "true")
                 .csv("s3a://ham/boyut/satis/magazalar.csv")
                 .select(F.col("magaza_id").cast("long").alias("magaza_id"), "sehir", "metrekare"))

    sorgu = (olaylar.join(magazalar, "magaza_id", "inner")
             .groupBy("magaza_id", "sehir", "metrekare")
             .agg(
                 F.sum(F.when(F.col("tur") == "satis", F.col("adet")).otherwise(0)).alias("satis_adedi"),
                 F.sum(F.when(F.col("tur") == "iade", F.col("adet")).otherwise(0)).alias("iade_adedi"),
                 F.count("*").alias("olay_sayisi"),
             )
             .withColumn("iade_orani_yuzde", F.round(F.col("iade_adedi") * 100.0 / F.col("satis_adedi"), 3))
             .orderBy(F.desc("iade_orani_yuzde")))

    t0 = time.perf_counter()
    satirlar = sorgu.collect()
    sure = time.perf_counter() - t0

    buf = io.StringIO()
    with redirect_stdout(buf):
        sorgu.explain(mode="formatted")

    with open("/kit/kanit/explain-1.txt", "w", encoding="utf-8") as f:
        f.write("# BSM 461 — Z5 Fiziksel Plan (explain(mode='formatted'))\n")
        f.write("# Grup: G211210575 | Sablon: satis | Sorgu: Magaza Bazinda Iade Orani (Join + Aggregation + Sort)\n")
        f.write("# Ayarlar: AQE=true, shuffle.partitions=20, autoBroadcastJoinThreshold=10MB\n")
        f.write(f"# Olculen sure: {sure:.3f} s | Sonuc satir sayisi: {len(satirlar)}\n\n")
        f.write(buf.getvalue())

    print(f"EXPLAIN_HAZIR sure={sure:.3f}s satir={len(satirlar)}", flush=True)
    print("SPARK_UI_READY http://localhost:4040/stages/", flush=True)
    time.sleep(22)
finally:
    spark.stop()
