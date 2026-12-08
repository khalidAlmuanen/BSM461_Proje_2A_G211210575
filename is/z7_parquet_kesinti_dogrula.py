
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

spark = (
    SparkSession.builder
    .appName("Z7ParquetKesintiDogrula")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("ERROR")

HEDEF = "s3a://islenmis/z7_2a_atomik_parquet"

try:
    print("=== Z7 PARQUET KESINTI SONRASI ===", flush=True)

    Path = spark._jvm.org.apache.hadoop.fs.Path
    yol = Path(HEDEF)

    fs = yol.getFileSystem(
        spark.sparkContext._jsc.hadoopConfiguration()
    )

    var_mi = fs.exists(yol)

    print("Klasor var:", var_mi, flush=True)

    normal_dosyalar = 0
    gecici_dosyalar = 0
    toplam_bayt = 0

    if var_mi:
        dosyalar = fs.listFiles(yol, True)

        while dosyalar.hasNext():
            dosya = dosyalar.next()
            adres = str(dosya.getPath())

            if adres.endswith(".parquet"):

                if "/_temporary/" in adres:
                    gecici_dosyalar += 1
                else:
                    normal_dosyalar += 1
                    toplam_bayt += int(dosya.getLen())

    print("Normal Parquet dosyasi:",
          normal_dosyalar, flush=True)

    print("Gecici Parquet dosyasi:",
          gecici_dosyalar, flush=True)

    print("Normal dosya boyutu (byte):",
          toplam_bayt, flush=True)

    if not var_mi:
        print("OKUMA DURUMU: KLASOR YOK", flush=True)

    else:
        try:
            tablo = spark.read.parquet(HEDEF)

            sonuc = tablo.agg(
                F.count("*").alias("kayit"),
                F.sum("adet").alias("adet")
            ).first()

            kayit = int(sonuc["kayit"])
            adet = int(sonuc["adet"] or 0)

            print("Parquet kayit:", kayit, flush=True)
            print("Parquet adet:", adet, flush=True)

            if kayit == 180372 and adet == 1706118:
                print(
                    "DURUM: BASLANGIC_OLCUMLERI_ESLESIYOR",
                    flush=True
                )

            else:
                print(
                    "DURUM: BASLANGIC_OLCUMLERI_DEGISTI",
                    flush=True
                )

        except Exception as hata:
            print(
                "OKUMA DURUMU: BASARISIZ",
                flush=True
            )

            print(
                "Hata tipi:",
                type(hata).__name__,
                flush=True
            )

            print(
                "Hata ozeti:",
                str(hata)[:500].replace("\n", " "),
                flush=True
            )

    print("KONTROL TAMAMLANDI", flush=True)

finally:
    spark.stop()