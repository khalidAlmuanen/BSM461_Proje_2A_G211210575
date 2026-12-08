# -*- coding: utf-8 -*-
"""Akis hatti (Z3 idempotentlik, Z8 akis, Z6 servis yazimi) - Sablon 2: satis / stok.

Kipler (--cikti):
  konsol : update modunda konsola yazar (gelistirme)
  mongo  : S1 (stok) ve S2 (ciro) sonuclarini MongoDB'ye idempotent upsert ile yazar
  s3     : S2 sonucunu KESINLESMIS olarak parquet'e yazar (append -> pencere + watermark sonrasi)
  tekil  : sadece tekrar ayiklar, 'satislar-tekil' konusuna yazar (2 asamali hat icin)
  deney  : watermark deneyi - 1 dk'lik pencerelerde sayilan olay toplamini yazdirir

--kaynak tekil : 'satislar-tekil' konusundan okur ve dropDuplicates uygulamaz.
"""
import argparse
import time
from datetime import datetime
from pyspark.sql import SparkSession, functions as F

ap = argparse.ArgumentParser()
ap.add_argument("--sablon", default="satis", choices=["log", "satis", "iot", "haber"])
ap.add_argument("--cikti", default="konsol", choices=["konsol", "s3", "mongo", "tekil", "deney"])
ap.add_argument("--kaynak", default="ham", choices=["ham", "tekil"])
ap.add_argument("--watermark", default="35 minutes",
                help="Kart: olaylar en fazla 30 dk gec gelir. 35 dk = 5 dk guvenlik payi (deney: 2 minutes)")
ap.add_argument("--pencere", default="1 hour", help="S2 pencere boyu")
ap.add_argument("--kayma", default="5 minutes", help="S2 kayma araligi ('son bir saat' icin kayan pencere)")
ap.add_argument("--kritik-esik", type=int, default=20, help="Kritik stok esigi (adet)")
ap.add_argument("--iade-stoga-eklenir", type=int, default=1, choices=[0, 1],
                help="1: iade edilen urun stoga geri doner (is kurali)")
ap.add_argument("--tetik", type=int, default=30, help="Trigger (sn). Uyari suresi <= 120 sn icin <= 30 onerilir")
ap.add_argument("--baslangic", default="earliest", choices=["earliest", "latest"])
ap.add_argument("--sure", type=int, default=0, help="0: sonsuz; >0: bu kadar sn sonra durdur")
ap.add_argument("--cp", default="", help="Checkpoint son eki (deneylerde temiz baslamak icin, ör. _d1)")
a = ap.parse_args()

KONU = "satislar" if a.kaynak == "ham" else "satislar-tekil"
SEMA = ("olay_zamani STRING, siparis_id STRING, magaza_id INT, urun_id INT, adet INT, "
        "birim_fiyat DOUBLE, tur STRING")
TETIK = f"{a.tetik} seconds"

spark = (SparkSession.builder
         .appName("akis-satis-stok-Z8")
         .config("spark.sql.shuffle.partitions", "6")
         .getOrCreate())
spark.sparkContext.setLogLevel("WARN")

# 0. Baslangic stoklari (urun bazinda; her magaza ayni baslangic stoguyla basliyor - VARSAYIM, raporda yaz)
baslangic_stok = (spark.read.option("header", True).option("inferSchema", True)
                  .csv("s3a://ham/satis_baslangic_stok.csv"))

# 1. Kafka'dan oku (H10)
ham = (spark.readStream.format("kafka")
       .option("kafka.bootstrap.servers", "kafka:29092")
       .option("subscribe", KONU)
       .option("startingOffsets", a.baslangic)
       .load())

# 2. Temizleme (Z10): eksik/bos zorunlu alan, adet<=0 ve gecersiz tur atilir (sayilip raporlanmali)
cozulmus = (ham.select(F.from_json(F.col("value").cast("string"), SEMA).alias("o"))
               .select("o.*")
               .withColumn("olay_zamani", F.to_timestamp("olay_zamani")))
gecerli = (cozulmus
           .dropna(subset=["olay_zamani", "siparis_id", "magaza_id", "urun_id", "adet", "tur"])
           .filter(F.col("adet") > 0)
           .filter(F.col("tur").isin("satis", "iade", "stok_girisi")))

# 3. Watermark + Z3 idempotentlik
#    - olay_zamani dedup anahtarinda OLMAK ZORUNDA: yoksa watermark eski durumu silemez (durum sonsuz buyur)
#    - siparis_id uretici her calistirmada S000000001'den basladigi icin tek basina guvenli degil
olaylar = gecerli.withWatermark("olay_zamani", a.watermark)
if a.kaynak == "ham":
    olaylar = olaylar.dropDuplicates(["siparis_id", "tur", "olay_zamani"])

# 4. Ortak is kurallari
iade_stok = F.col("adet") if a.iade_stoga_eklenir == 1 else F.lit(0)
islenmis = (olaylar
    .withColumn("net_ciro_etkisi",
        F.when(F.col("tur") == "satis", F.col("adet") * F.col("birim_fiyat"))
         .when(F.col("tur") == "iade", -F.col("adet") * F.col("birim_fiyat"))
         .otherwise(0.0))
    .withColumn("stok_etkisi",
        F.when(F.col("tur") == "satis", -F.col("adet"))
         .when(F.col("tur") == "iade", iade_stok)
         .when(F.col("tur") == "stok_girisi", F.col("adet"))
         .otherwise(0)))

# AKIS SORUSU 1 (S1): hangi magaza/urun kritik stok esiginin altina dustu?
# Pencere yok -> gec gelen olay atilmaz (sifir kayip), durum sinirli: 20 magaza x 500 urun.
stok_akisi = (islenmis
    .groupBy("magaza_id", "urun_id")
    .agg(F.sum("stok_etkisi").alias("net_stok_degisimi"),
         F.max("olay_zamani").alias("son_olay_zamani"))
    .join(F.broadcast(baslangic_stok), on="urun_id", how="left")
    .withColumn("baslangic", F.coalesce(F.col("baslangic_stok"), F.lit(100)))
    .withColumn("mevcut_stok", F.col("baslangic") + F.col("net_stok_degisimi"))
    .withColumn("kritik_mi", F.col("mevcut_stok") < a.kritik_esik)
    .select("magaza_id", "urun_id", "baslangic", "net_stok_degisimi",
            "mevcut_stok", "kritik_mi", "son_olay_zamani"))

# AKIS SORUSU 2 (S2): magaza bazinda son bir saatlik net satis cirosu (kayan pencere)
ciro_akisi = (islenmis
    .groupBy(F.window("olay_zamani", a.pencere, a.kayma), F.col("magaza_id"))
    .agg(F.round(F.sum("net_ciro_etkisi"), 2).alias("net_satis_cirosu"),
         F.count("siparis_id").alias("islem_sayisi")))

ciro_sutunlar = [F.col("window.start").cast("string").alias("pencere_baslangic"),
                 F.col("window.end").cast("string").alias("pencere_bitis"),
                 "magaza_id", "net_satis_cirosu", "islem_sayisi"]


def bekle(sorgular):
    if a.sure > 0:
        spark.streams.awaitAnyTermination(a.sure)
        for q in sorgular:
            if q.isActive:
                q.stop()
        print("[bilgi] sure doldu, sorgular durduruldu")
    else:
        spark.streams.awaitAnyTermination()


# 5. Ciktilar
if a.cikti == "konsol":
    q1 = (stok_akisi.filter(F.col("kritik_mi"))
          .writeStream.outputMode("update").format("console")
          .option("truncate", False).trigger(processingTime=TETIK).start())
    q2 = (ciro_akisi.writeStream.outputMode("update").format("console")
          .option("truncate", False).trigger(processingTime=TETIK).start())
    bekle([q1, q2])

elif a.cikti == "s3":
    # Append: pencere ancak (pencere sonu + watermark) gecince yazilir => KESINLESMIS sonuc.
    # Gecikme ~ pencere + watermark; 120 sn uyari suresi icin Mongo (update) yolu kullanilir.
    q2 = (ciro_akisi.select(*ciro_sutunlar)
          .writeStream.outputMode("append").format("parquet")
          .option("path", "s3a://islenmis/akis/satis_ciro/")
          .option("checkpointLocation", f"s3a://islenmis/_checkpoint/satis_ciro{a.cp}/")
          .trigger(processingTime=TETIK).start())
    bekle([q2])

elif a.cikti == "tekil":
    # 2 asamali hat: tekrar ayiklanmis olaylari ayri konuya yaz (her sorguda tek durumlu operator)
    # Konuyu once 3 bolumle olusturun: kafka-topics.sh --create --topic satislar-tekil --partitions 3
    cikti = olaylar.select(
        F.col("urun_id").cast("string").alias("key"),
        F.to_json(F.struct(F.col("olay_zamani").cast("string").alias("olay_zamani"),
                           "siparis_id", "magaza_id", "urun_id", "adet", "birim_fiyat", "tur")).alias("value"))
    q = (cikti.writeStream.format("kafka").outputMode("append")
         .option("kafka.bootstrap.servers", "kafka:29092")
         .option("topic", "satislar-tekil")
         .option("checkpointLocation", f"s3a://islenmis/_checkpoint/tekil{a.cp}/")
         .trigger(processingTime=TETIK).start())
    bekle([q])

elif a.cikti == "deney":
    # Watermark deneyi: 1 dk'lik pencerelerde sayilan toplam olay. update modunda watermark'in
    # gecirdigi pencerelere gelen olaylar SAYILMAZ -> toplam, kacirilan olayi olcer.
    sayac = {}

    def deney_yaz(df, bid):
        for r in df.collect():
            sayac[str(r["p"])] = r["sayi"]            # ayni pencere tekrar gelirse uzerine yazar
        print(f"[deney] batch={bid} pencere={len(sayac)} SAYILAN_TOPLAM={sum(sayac.values())}", flush=True)

    sayim = (olaylar.groupBy(F.window("olay_zamani", "1 minute"))
             .agg(F.count("*").alias("sayi"))
             .select(F.col("window.start").alias("p"), "sayi"))
    q = (sayim.writeStream.outputMode("update").foreachBatch(deney_yaz)
         .option("checkpointLocation", f"s3a://islenmis/_checkpoint/deney{a.cp}/")
         .trigger(processingTime=TETIK).start())
    bekle([q])
    print(f"[deney] SON SAYILAN_TOPLAM={sum(sayac.values())}  (uretici 'gonderilen' ile karsilastir)")

elif a.cikti == "mongo":
    _durum = {}

    def mongo_db():
        if "db" not in _durum:
            import pymongo
            istemci = pymongo.MongoClient("mongodb://mongo:27017/", serverSelectionTimeoutMS=5000)
            db = istemci["bsm461_satis"]
            db["stok_durumu"].create_index([("kritik_mi", 1), ("mevcut_stok", 1)])
            db["saatlik_ciro"].create_index([("magaza_id", 1), ("pencere_baslangic", -1)])
            db["saatlik_ciro"].create_index([("net_satis_cirosu", -1)])
            _durum["db"] = db
        return _durum["db"]

    def mongo_yaz(batch_df, batch_id, koleksiyon, id_alanlari):
        # Idempotent: _id'ye gore upsert -> batch yeniden calissa da sonuc degismez
        from pymongo import ReplaceOne
        kayitlar = [r.asDict() for r in batch_df.collect()]
        if not kayitlar:
            return
        simdi = datetime.utcnow()
        islemler = []
        for k in kayitlar:
            k["_id"] = "_".join(str(k[x]) for x in id_alanlari)
            k["guncelleme_zamani"] = simdi
            islemler.append(ReplaceOne({"_id": k["_id"]}, k, upsert=True))
        mongo_db()[koleksiyon].bulk_write(islemler, ordered=False)

    q1 = (stok_akisi.writeStream.outputMode("update")
          .foreachBatch(lambda df, bid: mongo_yaz(df, bid, "stok_durumu", ["magaza_id", "urun_id"]))
          .option("checkpointLocation", f"s3a://islenmis/_checkpoint/mongo_stok{a.cp}/")
          .trigger(processingTime=TETIK).start())

    q2 = (ciro_akisi.select(*ciro_sutunlar)
          .writeStream.outputMode("update")
          .foreachBatch(lambda df, bid: mongo_yaz(df, bid, "saatlik_ciro", ["magaza_id", "pencere_baslangic"]))
          .option("checkpointLocation", f"s3a://islenmis/_checkpoint/mongo_ciro{a.cp}/")
          .trigger(processingTime=TETIK).start())
    bekle([q1, q2])
