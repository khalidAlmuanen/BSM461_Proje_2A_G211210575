
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

spark = (
    SparkSession.builder
    .appName("Z5JoinPlanKontrol")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("ERROR")

try:
    # Deney icin sabit ayarlar
    spark.conf.set("spark.sql.adaptive.enabled", "false")
    spark.conf.set("spark.sql.autoBroadcastJoinThreshold", "-1")
    spark.conf.set("spark.sql.shuffle.partitions", "8")

    # 1. Olaylari oku
    olaylar = spark.read.parquet(
        "s3a://islenmis/satis/"
    )

    olaylar = olaylar.filter(
        F.col("tur").isin("satis", "iade")
        & F.col("magaza_id").isNotNull()
        & F.col("adet").isNotNull()
        & (F.col("adet") > 0)
    ).select("magaza_id", "tur", "adet")

    # 2. Magaza tablosunu oku
    magazalar = (
        spark.read
        .option("header", "true")
        .option("inferSchema", "true")
        .csv("s3a://ham/boyut/satis/magazalar.csv")
    )

    magazalar = magazalar.select(
        F.col("magaza_id").cast("long").alias("magaza_id"),
        "sehir"
    )

    # 3. Broadcast Join
    broadcast_join = olaylar.join(
        F.broadcast(magazalar),
        on="magaza_id",
        how="inner"
    )

    # 4. Sort Merge Join
    sortmerge_join = olaylar.join(
        magazalar.hint("merge"),
        on="magaza_id",
        how="inner"
    )

    # 5. Sorgu planlarini goster
    print("\n=== BROADCAST JOIN PLANI ===")
    broadcast_join.explain(mode="formatted")

    print("\n=== SORT MERGE JOIN PLANI ===")
    sortmerge_join.explain(mode="formatted")

    print("\nPlanlar olusturuldu.")
    print("SONUC: BASARILI")

finally:
    spark.stop()
