# -*- coding: utf-8 -*-
"""Z8 Watermark ve Gec Veri Deneyi:
Ayni topic uzerinden hem 2 dk hem 30 dk watermark ile gec veri kaybini
ve ham arsiv (sifir kayip) uzlastirmasini olcer.
"""
import argparse
import json
import time
from pyspark.sql import SparkSession, functions as F

ap = argparse.ArgumentParser()
ap.add_argument("--konu", required=True)
ap.add_argument("--watermark", required=True, help="Ornek: '2 minutes' veya '30 minutes'")
ap.add_argument("--pencere", default="1 minute")
ap.add_argument("--cikti-yol", required=True)
ap.add_argument("--checkpoint", required=True)
ap.add_argument("--ham-arsiv", default=None)
ap.add_argument("--max-sure-sn", type=int, default=120)
a = ap.parse_args()

SEMA = "olay_zamani STRING, siparis_id STRING, magaza_id INT, urun_id INT, adet INT, birim_fiyat DOUBLE, tur STRING"

spark = (SparkSession.builder
         .appName(f"z8-wm-{a.konu}")
         .config("spark.sql.shuffle.partitions", "6")
         .getOrCreate())
spark.sparkContext.setLogLevel("WARN")

try:
    ham = (spark.readStream.format("kafka")
           .option("kafka.bootstrap.servers", "kafka:29092")
           .option("subscribe", a.konu)
           .option("startingOffsets", "earliest")
           .option("maxOffsetsPerTrigger", 300)
           .load())

    ayr = (ham.select(F.from_json(F.col("value").cast("string"), SEMA).alias("o"))
              .select("o.*")
              .withColumn("olay_zamani", F.to_timestamp("olay_zamani")))

    temiz = (ayr.dropna(subset=["olay_zamani", "siparis_id", "magaza_id", "urun_id", "adet", "birim_fiyat", "tur"])
                .filter((F.col("adet") > 0) & (F.col("birim_fiyat") > 0)))

    tekil = (temiz
             .withWatermark("olay_zamani", a.watermark)
             .dropDuplicates(["olay_zamani", "siparis_id", "magaza_id", "urun_id", "adet", "birim_fiyat", "tur"]))

    ciro = (tekil
            .withColumn("net_ciro_etkisi",
                        F.when(F.col("tur") == "satis", F.col("adet") * F.col("birim_fiyat"))
                         .when(F.col("tur") == "iade", -F.col("adet") * F.col("birim_fiyat"))
                         .otherwise(0.0))
            .groupBy(F.window("olay_zamani", a.pencere), F.col("magaza_id"))
            .agg(F.round(F.sum("net_ciro_etkisi"), 2).alias("net_satis_cirosu"),
                 F.count("*").alias("islem_sayisi"))
            .select(F.col("window.start").alias("pencere_baslangic"),
                    F.col("window.end").alias("pencere_bitis"),
                    "magaza_id", "net_satis_cirosu", "islem_sayisi"))

    q = (ciro.writeStream.outputMode("append").format("parquet")
         .option("path", a.cikti_yol)
         .option("checkpointLocation", a.checkpoint)
         .trigger(processingTime="3 seconds")
         .start())

    q_arsiv = None
    if a.ham_arsiv:
        q_arsiv = (temiz.writeStream.outputMode("append").format("parquet")
                   .option("path", a.ham_arsiv)
                   .option("checkpointLocation", a.checkpoint.rstrip("/") + "_arsiv/")
                   .trigger(processingTime="3 seconds")
                   .start())

    t0 = time.time()
    gorulen_batch = {}
    bos_sayac = 0
    veri_geldi = False
    while time.time() - t0 < a.max_sure_sn:
        time.sleep(2)
        for p in q.recentProgress:
            bid = p.get("batchId")
            if bid is not None and bid not in gorulen_batch:
                gorulen_batch[bid] = p
        lp = q.lastProgress
        if lp:
            if lp.get("numInputRows", 0) > 0:
                veri_geldi = True
                bos_sayac = 0
            elif veri_geldi:
                bos_sayac += 1
                if bos_sayac >= 3:
                    break

    q.stop()
    if q_arsiv:
        time.sleep(4)
        q_arsiv.stop()

    # Batch referans sayimi
    k_df = (spark.read.format("kafka")
            .option("kafka.bootstrap.servers", "kafka:29092")
            .option("subscribe", a.konu)
            .option("startingOffsets", "earliest")
            .option("endingOffsets", "latest")
            .load())
    kafka_toplam = k_df.count()
    k_ayr = (k_df.select(F.from_json(F.col("value").cast("string"), SEMA).alias("o"))
                 .select("o.*")
                 .withColumn("olay_zamani", F.to_timestamp("olay_zamani")))
    k_temiz = (k_ayr.dropna(subset=["olay_zamani", "siparis_id", "magaza_id", "urun_id", "adet", "birim_fiyat", "tur"])
                    .filter((F.col("adet") > 0) & (F.col("birim_fiyat") > 0)))
    temiz_toplam = k_temiz.count()
    tekil_toplam = k_temiz.dropDuplicates(["olay_zamani", "siparis_id", "magaza_id", "urun_id", "adet", "birim_fiyat", "tur"]).count()

    # State operator metriklerini topla (dedup + aggregation ayri ayri)
    dedup_dropped = 0
    agg_dropped = 0
    toplam_islenen_girdi = 0
    for bid in sorted(gorulen_batch):
        p = gorulen_batch[bid]
        toplam_islenen_girdi += p.get("numInputRows", 0)
        for s in p.get("stateOperators", []):
            ad = s.get("operatorName", "")
            d = s.get("numRowsDroppedByWatermark", 0)
            if "dedupe" in ad.lower() or "dup" in ad.lower():
                dedup_dropped += d
            else:
                agg_dropped += d

    arsiv_tekil = None
    if a.ham_arsiv:
        try:
            a_df = spark.read.parquet(a.ham_arsiv)
            arsiv_tekil = a_df.dropDuplicates(["olay_zamani", "siparis_id", "magaza_id", "urun_id", "adet", "birim_fiyat", "tur"]).count()
        except Exception:
            arsiv_tekil = 0

    wm_toplam_atilan = dedup_dropped + agg_dropped
    islenmeyen_lag = max(0, kafka_toplam - toplam_islenen_girdi)
    if islenmeyen_lag == 0:
        kabul_edilen_tekil = max(0, tekil_toplam - wm_toplam_atilan)
        kayip_orani = round(100.0 * wm_toplam_atilan / tekil_toplam, 2) if tekil_toplam else 0.0
    else:
        kabul_edilen_tekil = None
        kayip_orani = round(100.0 * wm_toplam_atilan / toplam_islenen_girdi, 2) if toplam_islenen_girdi else 0.0

    ozet = {
        "konu": a.konu,
        "watermark": a.watermark,
        "pencere": a.pencere,
        "kafka_toplam_mesaj": kafka_toplam,
        "islenen_girdi_mesaj": toplam_islenen_girdi,
        "islenmeyen_lag_mesaj": islenmeyen_lag,
        "kirli_elenen": kafka_toplam - temiz_toplam,
        "tekrar_ayiklanan": temiz_toplam - tekil_toplam,
        "gecerli_tekil_olay": tekil_toplam,
        "watermark_atilan_dedup": dedup_dropped,
        "watermark_atilan_agg": agg_dropped,
        "watermark_atilan_toplam": wm_toplam_atilan,
        "watermark_kayip_yuzde": kayip_orani,
        "pencereye_giren_tekil": kabul_edilen_tekil,
        "ham_arsiv_uzlastirilan_tekil": arsiv_tekil,
    }
    print("Z8_WM_OZET=" + json.dumps(ozet, ensure_ascii=False))
finally:
    spark.stop()
