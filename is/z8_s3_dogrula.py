# -*- coding: utf-8 -*-
"""Z8 yeniden baslatma deneyi dogrulamasi (--cikti s3).

s3a://islenmis/akis/satis_ciro/ altindaki KESINLESMIS parquet ciktisini, ayni Kafka konusundan
batch olarak hesaplanan referansla pencere bazinda karsilastirir:
  - ayni (pencere, magaza) anahtari iki kez yazilmis mi?   -> CIFT
  - ciktidaki islem_sayisi referanstan farkli mi?           -> FARKLI
  - kapanmis olmasi gereken pencere ciktida yok mu?         -> KAYIP
Kuyruk: watermark'in gecmedigi son pencereler append modunda henuz yazilmaz; KAYIP sayilmaz.

Calistirma (--gec-orani 0 ile uretilen veri icin):
  docker compose exec -T spark spark-submit is/z8_s3_dogrula.py --watermark-dk 2
"""
import argparse
from datetime import timedelta
from pyspark.sql import SparkSession, functions as F

ap = argparse.ArgumentParser()
ap.add_argument("--watermark-dk", type=int, default=2)
ap.add_argument("--pencere", default="1 minute")
ap.add_argument("--yol", default="s3a://islenmis/akis/satis_ciro/")
a = ap.parse_args()

SEMA = ("olay_zamani STRING, siparis_id STRING, magaza_id INT, urun_id INT, adet INT, "
        "birim_fiyat DOUBLE, tur STRING")

spark = SparkSession.builder.appName("z8-s3-dogrula").getOrCreate()
spark.sparkContext.setLogLevel("ERROR")

try:
    # 1. Cikti
    try:
        s3 = spark.read.parquet(a.yol)
        s3_satir = s3.count()
    except Exception as e:
        print("[s3dogrula] cikti okunamadi (bos olabilir):", str(e)[:200])
        raise SystemExit(0)
    print("[s3dogrula] s3 cikti satiri (okunur okunmaz):", s3_satir)

    s3 = s3.select(F.col("pencere_baslangic").cast("string").alias("pb"),
                   F.col("magaza_id").cast("int").alias("magaza_id"),
                   F.col("islem_sayisi").cast("long").alias("s3_sayi"))

    cift = (s3.groupBy("pb", "magaza_id").count().filter(F.col("count") > 1))
    cift_anahtar = cift.count()

    # 2. Referans: ayni Kafka konusundan batch
    ham = (spark.read.format("kafka")
           .option("kafka.bootstrap.servers", "kafka:29092")
           .option("subscribe", "satislar")
           .option("startingOffsets", "earliest")
           .option("endingOffsets", "latest").load())
    olay = (ham.select(F.from_json(F.col("value").cast("string"), SEMA).alias("o")).select("o.*")
            .withColumn("olay_zamani", F.to_timestamp("olay_zamani"))
            .dropna(subset=["olay_zamani", "siparis_id", "magaza_id", "urun_id", "adet", "tur"])
            .filter(F.col("adet") > 0)
            .filter(F.col("tur").isin("satis", "iade", "stok_girisi"))
            .dropDuplicates(["siparis_id", "tur", "olay_zamani"]))
    toplam_olay = olay.count()
    max_olay = olay.agg(F.max("olay_zamani")).collect()[0][0]
    if max_olay is None:
        print("[s3dogrula] Kafka konusu bos veya gecerli olay yok; karsilastirma yapilamadi")
        raise SystemExit(0)

    ref = (olay.groupBy(F.window("olay_zamani", a.pencere), "magaza_id")
           .agg(F.count("siparis_id").alias("ref_sayi"))
           .select(F.col("window.start").cast("string").alias("pb"),
                   F.col("window.end").alias("pbit"), "magaza_id", "ref_sayi"))

    # 3. Karsilastirma
    s3_tek = s3.groupBy("pb", "magaza_id").agg(F.sum("s3_sayi").alias("s3_sayi"))
    birlesik = ref.join(s3_tek, on=["pb", "magaza_id"], how="full_outer")

    esles = birlesik.filter(F.col("ref_sayi").isNotNull() & F.col("s3_sayi").isNotNull())
    farkli = esles.filter(F.col("ref_sayi") != F.col("s3_sayi"))
    s3_fazla = birlesik.filter(F.col("ref_sayi").isNull())

    kapanis = max_olay - timedelta(minutes=a.watermark_dk + 1)  # 1 dk pay (yigin gecikmesi)
    ref_eksik = birlesik.filter(F.col("s3_sayi").isNull())
    kayip = ref_eksik.filter(F.col("pbit") <= F.lit(kapanis.strftime("%Y-%m-%d %H:%M:%S")).cast("timestamp"))
    kuyruk = ref_eksik.filter(F.col("pbit") > F.lit(kapanis.strftime("%Y-%m-%d %H:%M:%S")).cast("timestamp"))

    esles_ref_top = esles.agg(F.sum("ref_sayi")).collect()[0][0] or 0
    esles_s3_top = esles.agg(F.sum("s3_sayi")).collect()[0][0] or 0

    print("\n[s3dogrula] ===== SONUC =====")
    print("[s3dogrula] Kafka'daki gecerli tekil olay        :", toplam_olay)
    print("[s3dogrula] s3 cikti satiri                      :", s3_satir)
    print("[s3dogrula] CIFT yazilmis (pencere,magaza)       :", cift_anahtar)
    print("[s3dogrula] eslesen pencere sayisi               :", esles.count())
    print("[s3dogrula] FARKLI sayilan pencere               :", farkli.count())
    print("[s3dogrula] eslesen pencerelerde referans toplam :", esles_ref_top)
    print("[s3dogrula] eslesen pencerelerde s3 toplam       :", esles_s3_top)
    print("[s3dogrula] s3'te olup referansta olmayan        :", s3_fazla.count())
    print("[s3dogrula] KAYIP (kapanmis ama s3'te yok)       :", kayip.count())
    print("[s3dogrula] kuyruk (watermark gecmemis, normal)  :", kuyruk.count())
    print("[s3dogrula] max olay zamani / kapanis siniri     :", max_olay, "/", kapanis)
    if farkli.count() > 0:
        print("[s3dogrula] ilk farklar:")
        farkli.orderBy("pb", "magaza_id").show(10, truncate=False)
    if kayip.count() > 0:
        print("[s3dogrula] ilk kayiplar:")
        kayip.orderBy("pb", "magaza_id").show(10, truncate=False)
    print("[s3dogrula] YORUM: CIFT=0, FARKLI=0 ve KAYIP=0 ise kayip yok, cift sayim yok.")
finally:
    spark.stop()
