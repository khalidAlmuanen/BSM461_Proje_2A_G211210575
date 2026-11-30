# -*- coding: utf-8 -*-
from pyspark.sql import SparkSession, functions as F

spark = SparkSession.builder.appName("z3-carpiklik").getOrCreate()
spark.sparkContext.setLogLevel("WARN")

df = spark.read.json("s3a://ham/satis/")
toplam = df.count()

# Tekrar eden olay sayisi (Z3 Idempotentlik kaniti)
tekil = df.dropDuplicates(["siparis_id", "tur"]).count()
print(f"Toplam kayit: {toplam:,} | Tekil kayit: {tekil:,} | Tekrar eden: {toplam - tekil:,} (%{100*(toplam-tekil)/toplam:.2f})")

for aday in ["magaza_id", "urun_id"]:
    sayim = df.groupBy(aday).count().orderBy(F.desc("count"))
    en_buyuk = sayim.first()["count"]
    # 6 Kafka bolumune hash dagilimi simulasyonu
    bolum_dagilimi = (df.withColumn("bolum", F.abs(F.hash(F.col(aday))) % 6)
                        .groupBy("bolum").count().collect())
    sayilar = [r["count"] for r in bolum_dagilimi]
    oran = max(sayilar) / (sum(sayilar) / len(sayilar))
    print(f"Aday Anahtar: {aday} -> En buyuk pay: %{100*en_buyuk/toplam:.2f} | 6 Bolumde (En Dolu / Ort): {oran:.2f}x")

spark.stop()
