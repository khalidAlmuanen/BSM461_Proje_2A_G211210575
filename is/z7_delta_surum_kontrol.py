
import argparse
import time
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

ap = argparse.ArgumentParser(description="Z7 Delta Lake surumleme ve Time Travel dogrulamasi.")
ap.add_argument("--hedef", default="s3a://tablolar/z7_2a_satis_gunluk", help="Delta tablo yolu")
args = ap.parse_args()

spark = (
    SparkSession.builder
    .appName("Z7DeltaSurumKontrol")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("ERROR")

KAYNAK = "s3a://islenmis/satis/"
HEDEF = args.hedef

try:
    print("=== Z7 DELTA LAKE ===", flush=True)
    print("Spark surumu:", spark.version, flush=True)

    # 1. Hedef klasor zaten var mi? Tarihi tabloyu koru, gerekirse izole yol sec.
    yol = spark._jvm.org.apache.hadoop.fs.Path(HEDEF)
    fs = yol.getFileSystem(
        spark.sparkContext._jsc.hadoopConfiguration()
    )

    if fs.exists(yol):
        HEDEF = f"{HEDEF.rstrip('/')}_tekrar_{int(time.time())}"
        print("Mevcut Delta tablosu korundu; yeni izole hedef:", HEDEF, flush=True)
    else:
        print("Hedef klasor bos: EVET", flush=True)

    # 2. Z5'te kullanilan verileri oku.
    olaylar = spark.read.parquet(KAYNAK)

    if "tarih" not in olaylar.columns:
        raise RuntimeError("tarih sutunu bulunamadi!")

    toplam = olaylar.count()

    if toplam <= 0:
        raise RuntimeError("Kaynak Parquet verisi bos!")

    gecerli = olaylar.filter(
        F.col("tur").isin("satis", "iade")
        & F.col("magaza_id").isNotNull()
        & F.col("adet").isNotNull()
        & (F.col("adet") > 0)
    )

    beklenen_satir = gecerli.agg(
        F.count("*").alias("olay"),
        F.sum("adet").alias("adet")
    ).first()
    gecerli_sayi = int(beklenen_satir["olay"])
    beklenen_adet = int(beklenen_satir["adet"])

    if gecerli_sayi <= 0:
        raise RuntimeError("Gecerli satis/iade kaydi bulunamadi!")

    print("Toplam olay:", toplam, flush=True)
    print("Gecerli olay:", gecerli_sayi, flush=True)

    # 3. Tarihleri kontrol et.
    gunler = [
        satir["tarih"]
        for satir in (
            gecerli.select("tarih")
            .distinct()
            .orderBy("tarih")
            .collect()
        )
    ]

    if len(gunler) < 2 or any(g is None for g in gunler):
        raise RuntimeError("Surumleme icin en az 2 gun bulunamadi!")

    son_gun = gunler[-1]

    print("Gun sayisi:", len(gunler), flush=True)
    print("Son gun:", son_gun, flush=True)

    # 4. Gunluk Batch sonucu.
    gunluk = (
        gecerli
        .groupBy("tarih", "magaza_id", "tur")
        .agg(
            F.count("*").alias("olay_sayisi"),
            F.sum("adet").alias("adet_toplami")
        )
    )

    eski_gunler = gunluk.filter(
        F.col("tarih") < F.lit(son_gun)
    )

    yeni_gun = gunluk.filter(
        F.col("tarih") == F.lit(son_gun)
    )

    # 5. Version 0: ilk 13 gun.
    eski_gunler.write \
        .format("delta") \
        .mode("errorifexists") \
        .partitionBy("tarih") \
        .save(HEDEF)

    print("VERSION 0 YAZILDI", flush=True)

    # 6. Version 1: son gunu ekle.
    yeni_gun.write \
        .format("delta") \
        .mode("append") \
        .save(HEDEF)

    print("VERSION 1 YAZILDI", flush=True)

    # 7. Eski ve yeni surumu oku.
    v0 = (
        spark.read.format("delta")
        .option("versionAsOf", 0)
        .load(HEDEF)
    )

    v1 = (
        spark.read.format("delta")
        .option("versionAsOf", 1)
        .load(HEDEF)
    )

    def kontrol(df):
        satir = df.agg(
            F.sum("olay_sayisi").alias("olay"),
            F.sum("adet_toplami").alias("adet")
        ).first()
        return int(satir["olay"]), int(satir["adet"])

    eski_olay, eski_adet = kontrol(v0)
    yeni_olay, yeni_adet = kontrol(v1)

    print("Version 0 olay:", eski_olay, flush=True)
    print("Version 0 adet:", eski_adet, flush=True)

    print("Version 1 olay:", yeni_olay, flush=True)
    print("Version 1 adet:", yeni_adet, flush=True)

    if yeni_olay != gecerli_sayi:
        raise RuntimeError("Version 1 olay sayisi kaynakla eslesmiyor!")

    if yeni_adet != beklenen_adet:
        raise RuntimeError("Version 1 adet toplami kaynakla eslesmiyor!")

    if eski_olay >= yeni_olay:
        raise RuntimeError("Yeni gun eklenmemis!")

    # 8. Delta History.
    print("=== DELTA HISTORY ===", flush=True)

    history = spark.sql(
        "DESCRIBE HISTORY delta.`" + HEDEF + "`"
    )

    history.select(
        "version", "timestamp", "operation"
    ).show(truncate=False)

    surumler = {
        int(r["version"])
        for r in history.select("version").collect()
    }

    if 0 not in surumler or 1 not in surumler:
        raise RuntimeError("Delta surumleri eksik!")

    print("TIME TRAVEL: BASARILI", flush=True)
    print("VERI KONTROLU: BASARILI", flush=True)
    print("SONUC: BASARILI", flush=True)

finally:
    spark.stop()
