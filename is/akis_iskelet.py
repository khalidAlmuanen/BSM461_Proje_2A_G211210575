# -*- coding: utf-8 -*-
import argparse
import time
from pyspark.sql import SparkSession, functions as F

ap = argparse.ArgumentParser()
ap.add_argument("--sablon", default="satis", choices=["log", "satis", "iot", "haber"])
ap.add_argument("--konu", default="satislar", help="Kafka konusu (varsayilan: satislar)")
ap.add_argument("--cikti", default="konsol", choices=["konsol", "s3", "mongo"])
ap.add_argument("--watermark", default="30 minutes", help="Senaryo karti: 30 minutes (deney icin: 2 minutes)")
ap.add_argument("--pencere", default="1 hour", help="Ciro pencere boyutu (varsayilan: 1 hour; kisa S3 deneyi icin: 1 minute)")
ap.add_argument("--tetikleme", default="30 seconds", help="Trigger araligi (varsayilan: 30 seconds)")
ap.add_argument("--kritik-esik", type=int, default=20, help="Kritik stok uyari esigi")
ap.add_argument("--baslangic-offset", default="earliest", choices=["earliest", "latest"])
ap.add_argument("--s3-yol", default="s3a://islenmis/akis/satis_ciro/", help="S3 cikti yolu")
ap.add_argument("--checkpoint", default=None, help="Ozel checkpoint kok yolu (deney izolasyonu icin)")
ap.add_argument("--mongo-db", default="bsm461_satis", help="MongoDB veritabani adi")
ap.add_argument("--ham-arsiv", default=None, help="Sifir kayip uzlastirmasi icin ham olay arsiv S3 yolu (istege bagli)")
ap.add_argument("--sure-sn", type=int, default=0, help="Otomatik durdurma suresi saniye (0 = Ctrl+C'ye kadar)")
a = ap.parse_args()

KONU = a.konu
SEMA = "olay_zamani STRING, siparis_id STRING, magaza_id INT, urun_id INT, adet INT, birim_fiyat DOUBLE, tur STRING"

spark = (SparkSession.builder
         .appName("akis-satis-stok-Z8")
         .config("spark.sql.shuffle.partitions", "6")
         .getOrCreate())
spark.sparkContext.setLogLevel("WARN")

# 0. Baslangic stoklarini S3'ten oku (boyut tablosu)
baslangic_stok = (spark.read.option("header", True).option("inferSchema", True)
                  .csv("s3a://ham/satis_baslangic_stok.csv"))

# 1. Kafka'dan oku (H10)
ham = (spark.readStream.format("kafka")
       .option("kafka.bootstrap.servers", "kafka:29092")
       .option("subscribe", KONU)
       .option("startingOffsets", a.baslangic_offset)
       .load())

# 2. Temizleme ve Z3 Idempotentlik (Tekrar eden olaylari watermark siniri icinde ayikla)
# Not: uretici.py her yeniden baslatmada siparis_id sayacini S000000001'den baslatir;
# gercek tekrarlar ayni olayin birebir kopyasidir. olay_zamani + is alanlari ile
# hem state watermark ile sinirlanir hem de yeni calistirmadaki olaylar yanlislikla silinmez.
ayristirilmis = (ham.select(F.from_json(F.col("value").cast("string"), SEMA).alias("o"))
                    .select("o.*")
                    .withColumn("olay_zamani", F.to_timestamp("olay_zamani")))

olaylar = (ayristirilmis
              .dropna(subset=["olay_zamani", "siparis_id", "magaza_id", "urun_id", "adet", "birim_fiyat", "tur"])
              .filter((F.col("adet") > 0) & (F.col("birim_fiyat") > 0))
              .withWatermark("olay_zamani", a.watermark)
              .dropDuplicates(["olay_zamani", "siparis_id", "magaza_id", "urun_id", "adet", "birim_fiyat", "tur"]))

# 3. Ortak Is Kurallari (Ciro ve Stok Etkisi)
islenmis = (olaylar
    .withColumn("net_ciro_etkisi",
        F.when(F.col("tur") == "satis", F.col("adet") * F.col("birim_fiyat"))
         .when(F.col("tur") == "iade", -F.col("adet") * F.col("birim_fiyat"))
         .otherwise(0.0))
    .withColumn("stok_etkisi",
        F.when(F.col("tur") == "satis", -F.col("adet"))
         .when(F.col("tur").isin("iade", "stok_girisi"), F.col("adet"))
         .otherwise(0)))

# AKIS SORUSU 1: Hangi magazalarda hangi urunlerin stoklari kritik seviyenin altina dustu?
stok_akisi = (islenmis
    .groupBy("magaza_id", "urun_id")
    .agg(F.sum("stok_etkisi").alias("net_stok_degisimi"),
         F.max("olay_zamani").alias("son_olay_zamani"))
    .join(baslangic_stok, on=["urun_id"], how="left")
    .withColumn("baslangic", F.coalesce(F.col("baslangic_stok"), F.lit(100)))
    .withColumn("mevcut_stok", F.col("baslangic") + F.col("net_stok_degisimi"))
    .withColumn("kritik_mi", F.col("mevcut_stok") < a.kritik_esik))

# AKIS SORUSU 2: Magaza bazinda son bir saatlik net satis cirosu nasil degismektedir?
ciro_akisi = (islenmis
    .groupBy(F.window("olay_zamani", a.pencere), F.col("magaza_id"))
    .agg(F.round(F.sum("net_ciro_etkisi"), 2).alias("net_satis_cirosu"),
         F.count("siparis_id").alias("islem_sayisi")))

# Opsiyonel sifir-kayip ham arsiv hatti (watermark dusurmesi olmadan tum gecerli olaylari saklar)
if a.ham_arsiv:
    arsiv_cp = (a.checkpoint.rstrip("/") + "_ham_arsiv/") if a.checkpoint else "s3a://islenmis/_checkpoint/ham_arsiv/"
    q_arsiv = (ayristirilmis
               .dropna(subset=["olay_zamani", "siparis_id", "magaza_id", "urun_id", "adet", "birim_fiyat", "tur"])
               .filter((F.col("adet") > 0) & (F.col("birim_fiyat") > 0))
               .writeStream.outputMode("append").format("parquet")
               .option("path", a.ham_arsiv)
               .option("checkpointLocation", arsiv_cp)
               .trigger(processingTime=a.tetikleme).start())

# 4. Cikti Akislari (Trigger: 30 sn -> Uyari suresi <= 120 sn sartini saglar)
if a.cikti == "konsol":
    q1 = (stok_akisi.filter(F.col("kritik_mi") == True)
          .writeStream.outputMode("update").format("console")
          .option("truncate", False).trigger(processingTime=a.tetikleme).start())
    q2 = (ciro_akisi.writeStream.outputMode("update").format("console")
          .option("truncate", False).trigger(processingTime=a.tetikleme).start())
    if a.sure_sn > 0:
        time.sleep(a.sure_sn)
        for s in list(spark.streams.active):
            s.stop()
        spark.stop()
    else:
        spark.streams.awaitAnyTermination()

elif a.cikti == "s3":
    s3_cp = a.checkpoint or "s3a://islenmis/_checkpoint/satis_ciro/"
    q2 = (ciro_akisi
          .select(F.col("window.start").alias("pencere_baslangic"),
                  F.col("window.end").alias("pencere_bitis"),
                  "magaza_id", "net_satis_cirosu", "islem_sayisi")
          .writeStream.outputMode("append").format("parquet")
          .option("path", a.s3_yol)
          .option("checkpointLocation", s3_cp)
          .trigger(processingTime=a.tetikleme).start())
    if a.sure_sn > 0:
        time.sleep(a.sure_sn)
        for s in list(spark.streams.active):
            s.stop()
        spark.stop()
    else:
        q2.awaitTermination()

elif a.cikti == "mongo":
    import pymongo

    _indeksler_hazir = set()

    def mongo_yaz(batch_df, batch_id, koleksiyon_adi, id_alanlari):
        kayitlar = [row.asDict() for row in batch_df.collect()]
        if not kayitlar:
            return
        client = pymongo.MongoClient("mongodb://mongo:27017/")
        try:
            db = client[a.mongo_db]
            col = db[koleksiyon_adi]
            if koleksiyon_adi not in _indeksler_hazir:
                if koleksiyon_adi == "stok_durumu":
                    col.create_index([("kritik_mi", 1), ("mevcut_stok", 1)])
                    col.create_index([("magaza_id", 1), ("urun_id", 1)], unique=True)
                elif koleksiyon_adi == "saatlik_ciro":
                    col.create_index([("net_satis_cirosu", -1)])
                    col.create_index([("magaza_id", 1), ("pencere_baslangic", 1)])
                _indeksler_hazir.add(koleksiyon_adi)
            islemler = []
            for k in kayitlar:
                doc_id = "_".join(str(k[alan]) for alan in id_alanlari)
                k["_id"] = doc_id
                islemler.append(pymongo.ReplaceOne({"_id": doc_id}, k, upsert=True))
            if islemler:
                col.bulk_write(islemler, ordered=False)
        finally:
            client.close()

    stok_cp = (a.checkpoint.rstrip("/") + "_mongo_stok/") if a.checkpoint else "s3a://islenmis/_checkpoint/mongo_stok/"
    ciro_cp = (a.checkpoint.rstrip("/") + "_mongo_ciro/") if a.checkpoint else "s3a://islenmis/_checkpoint/mongo_ciro/"

    q1 = (stok_akisi.writeStream.outputMode("update")
          .foreachBatch(lambda df, bid: mongo_yaz(df, bid, "stok_durumu", ["magaza_id", "urun_id"]))
          .option("checkpointLocation", stok_cp)
          .trigger(processingTime=a.tetikleme).start())

    q2 = (ciro_akisi
          .select(F.col("window.start").cast("string").alias("pencere_baslangic"),
                  F.col("window.end").cast("string").alias("pencere_bitis"),
                  "magaza_id", "net_satis_cirosu", "islem_sayisi")
          .writeStream.outputMode("update")
          .foreachBatch(lambda df, bid: mongo_yaz(df, bid, "saatlik_ciro", ["magaza_id", "pencere_baslangic"]))
          .option("checkpointLocation", ciro_cp)
          .trigger(processingTime=a.tetikleme).start())

    if a.sure_sn > 0:
        time.sleep(a.sure_sn)
        for s in list(spark.streams.active):
            s.stop()
        spark.stop()
    else:
        spark.streams.awaitAnyTermination()
