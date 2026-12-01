
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

spark = (
    SparkSession.builder
    .appName("Z7AtomikBaslangic")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("ERROR")

KAYNAK = "s3a://islenmis/satis/"
DELTA = "s3a://tablolar/z7_2a_atomik_delta"
PARQUET = "s3a://islenmis/z7_2a_atomik_parquet"

try:
    print("=== Z7 ATOMIK TEST BASLANGICI ===", flush=True)
    print("Spark surumu:", spark.version, flush=True)

    # Deney klasorlerini kontrol et.
    hadoop = spark.sparkContext._jsc.hadoopConfiguration()
    Path = spark._jvm.org.apache.hadoop.fs.Path

    for adres in [DELTA, PARQUET]:
        yol = Path(adres)
        fs = yol.getFileSystem(hadoop)

        if fs.exists(yol):
            raise RuntimeError(
                "Deney klasoru zaten var: " + adres
            )

    print("Deney klasorleri bos: EVET", flush=True)

    # Daha once dogrulanan Parquet kaynagini oku.
    kaynak = spark.read.parquet(KAYNAK)

    # Baslangic verisi: ilk gun.
    veri = kaynak.filter(
        F.col("tarih") == F.to_date(
            F.lit("2026-11-12")
        )
    )

    kaynak_sayi = veri.count()

    print("Baslangic kayit sayisi:",
          kaynak_sayi, flush=True)

    if kaynak_sayi != 180372:
        raise RuntimeError(
            "Beklenen ilk gun kayit sayisi farkli!"
        )

    # Ayni veriyi Delta olarak yaz.
    veri.write \
        .format("delta") \
        .mode("errorifexists") \
        .save(DELTA)

    print("DELTA YAZMA: TAMAMLANDI", flush=True)

    # Ayni veriyi normal Parquet olarak yaz.
    veri.write \
        .format("parquet") \
        .mode("errorifexists") \
        .save(PARQUET)

    print("PARQUET YAZMA: TAMAMLANDI", flush=True)

    # Iki ciktiyi tekrar okuyup dogrula.
    delta_veri = spark.read.format("delta").load(DELTA)
    parquet_veri = spark.read.parquet(PARQUET)

    def kontrol(df):
        satir = df.agg(
            F.count("*").alias("sayisi"),
            F.sum("adet").alias("toplam")
        ).first()

        return (
            int(satir["sayisi"]),
            int(satir["toplam"])
        )

    kaynak_sonuc = kontrol(veri)
    delta_sonuc = kontrol(delta_veri)
    parquet_sonuc = kontrol(parquet_veri)

    print("Kaynak sonuc:", kaynak_sonuc, flush=True)
    print("Delta sonuc:", delta_sonuc, flush=True)
    print("Parquet sonuc:", parquet_sonuc, flush=True)

    if not (
        kaynak_sonuc == delta_sonuc == parquet_sonuc
    ):
        raise RuntimeError(
            "Baslangic tablolari birbirinden farkli!"
        )

    # Delta'nin ilk surumunu kontrol et.
    history = spark.sql(
        "DESCRIBE HISTORY delta.`" + DELTA + "`"
    )

    print("=== DELTA HISTORY ===", flush=True)

    history.select(
        "version", "operation"
    ).show(truncate=False)

    surumler = [
        int(r["version"])
        for r in history.select("version").collect()
    ]

    if surumler != [0]:
        raise RuntimeError(
            "Beklenen Delta Version 0 bulunamadi!"
        )

    print("BASLANGIC VERILERI: DOGRU", flush=True)
    print("SONUC: BASARILI", flush=True)

finally:
    spark.stop()
