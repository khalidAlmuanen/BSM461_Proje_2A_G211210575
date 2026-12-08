
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

spark = (
    SparkSession.builder
    .appName("Z7DeltaKesintiDogrula")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("ERROR")

HEDEF = "s3a://tablolar/z7_2a_atomik_delta"

try:
    print("=== Z7 DELTA KESINTI SONRASI ===", flush=True)
    print("Spark surumu:", spark.version, flush=True)

    # Yalnizca okuma yapilir.
    history = spark.sql(
        "DESCRIBE HISTORY delta.`" + HEDEF + "`"
    )

    history.select(
        "version", "timestamp", "operation"
    ).show(truncate=False)

    surum = int(
        history.agg(
            F.max("version").alias("v")
        ).first()["v"]
    )

    print("Son Delta surumu:", surum, flush=True)

    tablo = spark.read.format("delta").load(HEDEF)

    sonuc = tablo.agg(
        F.count("*").alias("kayit"),
        F.sum("adet").alias("adet")
    ).first()

    kayit = int(sonuc["kayit"])
    adet = int(sonuc["adet"])

    print("Delta kayit:", kayit, flush=True)
    print("Delta adet:", adet, flush=True)

    # Delta'nin aktif dosyalari.
    aktif = {
        adres.rsplit("/", 1)[-1]
        for adres in tablo.inputFiles()
    }

    # S3 klasorundeki fiziksel Parquet dosyalari.
    Path = spark._jvm.org.apache.hadoop.fs.Path

    yol = Path(HEDEF)
    fs = yol.getFileSystem(
        spark.sparkContext._jsc.hadoopConfiguration()
    )

    fiziksel = set()
    dosyalar = fs.listFiles(yol, True)

    while dosyalar.hasNext():
        dosya = dosyalar.next()
        adres = str(dosya.getPath())

        if (
            adres.endswith(".parquet")
            and "/_delta_log/" not in adres
        ):
            fiziksel.add(
                adres.rsplit("/", 1)[-1]
            )

    fazladan = fiziksel - aktif

    print("Aktif Parquet dosyasi:", len(aktif), flush=True)
    print("Fiziksel Parquet dosyasi:", len(fiziksel), flush=True)
    print("Aktif olmayan dosya:", len(fazladan), flush=True)

    print("=== SON KONTROL ===", flush=True)

    if surum == 0 and kayit == 180372 and adet == 1706118:
        print("DELTA TABLOSU: KORUNDU", flush=True)
    else:
        print("DELTA TABLOSU: DEGISTI - INCELE", flush=True)

    if fazladan:
        print(
            "Commit edilmemis dosyalar olabilir.",
            flush=True
        )
    else:
        print(
            "Fazladan Parquet dosyasi tespit edilmedi.",
            flush=True
        )

    print("KONTROL TAMAMLANDI", flush=True)

finally:
    spark.stop()
