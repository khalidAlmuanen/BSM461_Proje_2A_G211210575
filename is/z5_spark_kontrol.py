
from pyspark.sql import SparkSession

spark = SparkSession.builder.appName("Z5SparkKontrol").getOrCreate()

try:
    print("\n=== Z5 SPARK KONTROL ===")

    print("Spark surumu:", spark.version)
    print("Calisma modu:", spark.sparkContext.master)

    veri = spark.range(1000)
    sayi = veri.count()

    print("Kayit sayisi:", sayi)

    if sayi == 1000:
        print("SONUC: BASARILI")
    else:
        raise RuntimeError("Kayit sayisi hatali!")

finally:
    spark.stop()
