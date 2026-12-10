
import argparse
import csv
import time
from pathlib import Path
from pyspark.sql import SparkSession, functions as F

ap = argparse.ArgumentParser(description="Z5 Batch 1: En cok satilan urunler ve kategoriler.")
ap.add_argument("--cikti-dizin", default=None, help="CSV cikti dizini (varsayilan: tarihi kanit korunur)")
args = ap.parse_args()

spark = (
    SparkSession.builder
    .appName("Z5Batch1UrunKategori")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("ERROR")

try:
    baslangic = time.perf_counter()

    # 1. S3'ten verileri oku
    satislar = spark.read.parquet(
        "s3a://islenmis/satis/"
    )

    urunler = (
        spark.read
        .option("header", "true")
        .option("inferSchema", "true")
        .csv("s3a://ham/boyut/satis/urunler.csv")
    )

    print("\n=== Z5 BATCH 1 ===")

    toplam = satislar.count()
    print("Toplam olay:", toplam)
    print("Urun tablosu:", urunler.count())

    if toplam <= 0:
        raise RuntimeError("Kaynak Parquet verisi bos!")

    # 2. Sadece satis olaylari
    satis = satislar.filter(F.col("tur") == "satis")
    satis_sayisi = satis.count()

    gecerli = satis.filter(
        F.col("urun_id").isNotNull()
        & F.col("adet").isNotNull()
    )

    gecerli_sayisi = gecerli.count()

    print("Satis olayi:", satis_sayisi)
    print("Eksik alanli satis:", satis_sayisi - gecerli_sayisi)

    # 3. Urun bazinda toplam satis adedi
    urun_ozet = (
        gecerli.groupBy("urun_id")
        .agg(F.sum("adet").alias("toplam_adet"))
    )

    # 4. Urun tablosu ile JOIN
    urun_boyut = urunler.select(
        F.col("urun_id").cast("long").alias("urun_id"),
        "kategori"
    )

    birlesik = urun_ozet.join(
        urun_boyut, on="urun_id", how="left"
    )

    eslesmeyen = birlesik.filter(
        F.col("kategori").isNull()
    ).count()

    print("Kategori eslesmeyen urun:", eslesmeyen)

    # 5. En cok satilan 10 urun
    ilk10 = (
        birlesik.orderBy(
            F.desc("toplam_adet"),
            F.asc("urun_id")
        )
        .limit(10)
        .collect()
    )

    # 6. Kategori bazinda satis
    kategori_ozet = (
        birlesik.fillna("Bilinmiyor", subset=["kategori"])
        .groupBy("kategori")
        .agg(F.sum("toplam_adet").alias("toplam_adet"))
        .orderBy(F.desc("toplam_adet"))
        .collect()
    )

    print("\n=== EN COK SATILAN 10 URUN ===")
    for satir in ilk10:
        print(satir.urun_id, satir.toplam_adet)

    print("\n=== KATEGORI SATISLARI ===")
    for satir in kategori_ozet:
        print(satir.kategori, satir.toplam_adet)

    # 7. Kanit dosyalarini koruyarak kaydet
    if args.cikti_dizin:
        hedef_dizin = Path(args.cikti_dizin)
    elif (Path("/kit/kanit/z5_batch1_top10.csv").exists()
          or Path("/kit/kanit/z5_batch1_kategori.csv").exists()):
        hedef_dizin = Path("/kit/kanit/yeniden_calistirma")
        print("Tarihi kanit korundu; yeni cikti dizini:", hedef_dizin)
    else:
        hedef_dizin = Path("/kit/kanit")
    hedef_dizin.mkdir(parents=True, exist_ok=True)
    dosya1 = hedef_dizin / "z5_batch1_top10.csv"
    dosya2 = hedef_dizin / "z5_batch1_kategori.csv"

    with open(dosya1, "w", newline="", encoding="utf-8") as f:
        yazici = csv.writer(f)
        yazici.writerow(["urun_id", "kategori", "toplam_adet"])
        for r in ilk10:
            yazici.writerow([r.urun_id, r.kategori, r.toplam_adet])

    with open(dosya2, "w", newline="", encoding="utf-8") as f:
        yazici = csv.writer(f)
        yazici.writerow(["kategori", "toplam_adet"])
        for r in kategori_ozet:
            yazici.writerow([r.kategori, r.toplam_adet])

    print("\nToplam sure (s):", round(
        time.perf_counter() - baslangic, 2
    ))
    print("SONUC: BASARILI")

finally:
    spark.stop()
