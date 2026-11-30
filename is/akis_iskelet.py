# -*- coding: utf-8 -*-
import argparse
from pyspark.sql import SparkSession, functions as F

ap = argparse.ArgumentParser()
ap.add_argument("--sablon", default="satis", choices=["log", "satis", "iot", "haber"])
ap.add_argument("--cikti", default="konsol", choices=["konsol", "s3", "mongo"])
ap.add_argument("--watermark", default="30 minutes", help="Senaryo kartı: 30 minutes (deney için: 2 minutes)")
ap.add_argument("--kritik-esik", type=int, default=20, help="Kritik stok uyarı eşiği")
a = ap.parse_args()

KONU = "satislar"
SEMA = "olay_zamani STRING, siparis_id STRING, magaza_id INT, urun_id INT, adet INT, birim_fiyat DOUBLE, tur STRING"

spark = (SparkSession.builder
         .appName("akis-satis-stok-Z8")
         .config("spark.sql.shuffle.partitions", "6")
         .getOrCreate())
spark.sparkContext.setLogLevel("WARN")

# 0. Başlangıç stoklarını S3'ten oku (boyut tablosu)
baslangic_stok = (spark.read.option("header", True).option("inferSchema", True)
                  .csv("s3a://ham/boyut/satis/satis_baslangic_stok.csv"))

# 1. Kafka'dan oku (H10)
ham = (spark.readStream.format("kafka")
       .option("kafka.bootstrap.servers", "kafka:29092")
       .option("subscribe", KONU)
       .option("startingOffsets", "earliest")
       .load())

# 2. Temizleme ve Z3 İdempotentlik (Tekrar eden olayları ayıkla)
olaylar = (ham.select(F.from_json(F.col("value").cast("string"), SEMA).alias("o"))
              .select("o.*")
              .withColumn("olay_zamani", F.to_timestamp("olay_zamani"))
              .dropna(subset=["olay_zamani", "siparis_id", "magaza_id", "urun_id", "adet", "tur"])
              .filter(F.col("adet") > 0)
              .withWatermark("olay_zamani", a.watermark)
              .dropDuplicates(["siparis_id", "tur"]))

# 3. Ortak İş Kuralları (Ciro ve Stok Etkisi)
islenmis = (olaylar
    .withColumn("net_ciro_etkisi",
        F.when(F.col("tur") == "satis", F.col("adet") * F.col("birim_fiyat"))
         .when(F.col("tur") == "iade", -F.col("adet") * F.col("birim_fiyat"))
         .otherwise(0.0))
    .withColumn("stok_etkisi",
        F.when(F.col("tur") == "satis", -F.col("adet"))
         .when(F.col("tur").isin("iade", "stok_girisi"), F.col("adet"))
         .otherwise(0)))

# AKIS SORUSU 1: Hangi mağazalarda hangi ürünlerin stokları kritik seviyenin altına düştü?
stok_akisi = (islenmis
    .groupBy("magaza_id", "urun_id")
    .agg(F.sum("stok_etkisi").alias("net_stok_degisimi"),
         F.max("olay_zamani").alias("son_olay_zamani"))
    .join(baslangic_stok, on=["magaza_id", "urun_id"], how="left")
    .withColumn("baslangic", F.coalesce(F.col("baslangic_stok"), F.lit(100)))
    .withColumn("mevcut_stok", F.col("baslangic") + F.col("net_stok_degisimi"))
    .withColumn("kritik_mi", F.col("mevcut_stok") < a.kritik_esik))

# AKIS SORUSU 2: Mağaza bazında son bir saatlik net satış cirosu nasıl değişmektedir?
ciro_akisi = (islenmis
    .groupBy(F.window("olay_zamani", "1 hour"), F.col("magaza_id"))
    .agg(F.round(F.sum("net_ciro_etkisi"), 2).alias("net_satis_cirosu"),
         F.count("siparis_id").alias("islem_sayisi")))

# 4. Çıktı Akışları (Trigger: 30 sn -> Uyarı süresi <= 120 sn şartını sağlar)
if a.cikti == "konsol":
    q1 = (stok_akisi.filter(F.col("kritik_mi") == True)
          .writeStream.outputMode("update").format("console")
          .option("truncate", False).trigger(processingTime="30 seconds").start())
    q2 = (ciro_akisi.writeStream.outputMode("update").format("console")
          .option("truncate", False).trigger(processingTime="30 seconds").start())
    spark.streams.awaitAnyTermination()

elif a.cikti == "s3":
    # Checkpoint ile Tam-Bir-Kez (Exactly-Once) garantisi
    q2 = (ciro_akisi
          .select(F.col("window.start").alias("pencere_baslangic"),
                  F.col("window.end").alias("pencere_bitis"),
                  "magaza_id", "net_satis_cirosu", "islem_sayisi")
          .writeStream.outputMode("append").format("parquet")
          .option("path", "s3a://islenmis/akis/satis_ciro/")
          .option("checkpointLocation", "s3a://islenmis/_checkpoint/satis_ciro/")
          .trigger(processingTime="30 seconds").start())
    q2.awaitTermination()
  
