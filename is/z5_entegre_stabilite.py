
import time

from pyspark.sql import SparkSession
from pyspark.sql import functions as F


spark = (
    SparkSession.builder
    .appName("Z5EntegreStabilite")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("ERROR")

try:
    baslangic = time.perf_counter()

    spark.conf.set("spark.sql.adaptive.enabled", "false")
    spark.conf.set("spark.sql.autoBroadcastJoinThreshold", "-1")
    spark.conf.set("spark.sql.shuffle.partitions", "8")

    print("\n=== Z5 ENTEGRE STABILITE TESTI ===")
    print("Spark surumu:", spark.version)
    print("Calisma modu:", spark.sparkContext.master)

    # 1. Tum tarihsel olaylari oku
    olaylar = spark.read.parquet(
        "s3a://islenmis/satis/"
    )

    toplam = olaylar.count()

    print("Toplam olay:", toplam)

    if toplam != 2994056:
        raise RuntimeError("Toplam olay sayisi hatali!")

    # 2. Gecerli satis ve iade olaylari
    gecerli = olaylar.filter(
        F.col("tur").isin("satis", "iade")
        & F.col("magaza_id").isNotNull()
        & F.col("adet").isNotNull()
        & (F.col("adet") > 0)
    ).select("magaza_id", "tur", "adet")

    gecerli_sayisi = gecerli.count()

    print("Gecerli olay:", gecerli_sayisi)

    if gecerli_sayisi != 2811833:
        raise RuntimeError("Gecerli olay sayisi hatali!")

    # 3. Magaza tablosu
    magazalar = (
        spark.read
        .option("header", "true")
        .option("inferSchema", "true")
        .csv("s3a://ham/boyut/satis/magazalar.csv")
        .select(
            F.col("magaza_id").cast("long").alias("magaza_id"),
            "sehir"
        )
    )

    magaza_sayisi = magazalar.count()
    tekil_sayisi = magazalar.select(
        "magaza_id"
    ).distinct().count()

    if magaza_sayisi != 20 or tekil_sayisi != 20:
        raise RuntimeError("Magaza tablosu hatali!")

    # 4. Iki farkli join yontemi
    def sorgu(yontem):

        if yontem == "broadcast":
            boyut = F.broadcast(magazalar)
        else:
            boyut = magazalar.hint("merge")

        birlesik = gecerli.join(
            boyut,
            on="magaza_id",
            how="inner"
        )

        sonuc = (
            birlesik
            .groupBy("magaza_id", "sehir")
            .agg(
                F.count("*").alias("olay_sayisi"),
                F.sum("adet").alias("adet_toplami"),
                F.sum(
                    F.when(
                        F.col("tur") == "satis", 1
                    ).otherwise(0)
                ).alias("satis_olayi")
            )
            .orderBy("magaza_id")
        )

        return sonuc

    referans = None

    for yontem in ["broadcast", "sortmerge"]:

        t0 = time.perf_counter()
        satirlar = sorgu(yontem).collect()
        sure = time.perf_counter() - t0

        kontrol = [tuple(r) for r in satirlar]

        if len(kontrol) != 20:
            raise RuntimeError("Magaza sonuc sayisi hatali!")

        olay_toplami = sum(r[2] for r in kontrol)
        adet_toplami = sum(r[3] for r in kontrol)
        satis_toplami = sum(r[4] for r in kontrol)

        if (
            olay_toplami != 2811833
            or adet_toplami != 8434542
            or satis_toplami != 2691965
        ):
            raise RuntimeError(
                "Join toplamlari hatali!"
            )

        if referans is None:
            referans = kontrol
        elif kontrol != referans:
            raise RuntimeError(
                "Join sonuclari birbirinden farkli!"
            )

        print(
            "Join:", yontem,
            "| Sure:", round(sure, 2), "s",
            "| Kontrol: OK"
        )

    print("Iki join sonucu ayni: EVET")

    # 5. Spark'i acik tutarak heartbeat kontrolu
    print("Heartbeat kontrolu: 75 saniye")

    time.sleep(75)

    # 6. Bekleme sonrasinda yeni Spark islemi
    son_kontrol = spark.range(1000).count()

    if son_kontrol != 1000:
        raise RuntimeError(
            "Heartbeat sonrasi Spark kontrolu basarisiz!"
        )

    print("Heartbeat sonrasi Spark kontrolu: BASARILI")

    print(
        "Toplam sure:",
        round(time.perf_counter() - baslangic, 2),
        "s"
    )

    print("SONUC: BASARILI")

finally:
    spark.stop()
