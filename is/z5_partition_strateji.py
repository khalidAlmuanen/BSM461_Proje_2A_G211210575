
import csv
from pathlib import Path

from pyspark.sql import SparkSession
from pyspark.sql import functions as F


# Sonuc dosyasi
hedef = Path("/kit/kanit/z5_partition_strateji.csv")

# Eski olcum dosyasini koru
if hedef.exists():
    raise SystemExit("Olcum dosyasi zaten var!")


# Spark oturumunu baslat
spark = (
    SparkSession.builder
    .appName("Z5PartitionStrateji")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("ERROR")

try:
    print("\n=== Z5 PARTITION STRATEJI DENEYI ===")

    # 1. Daha once olctugumuz magaza verilerini oku
    veri = (
        spark.read
        .option("header", "true")
        .csv("/kit/kanit/z5_skew_olcumleri.csv")
    )

    # 2. Sutun adlarindaki bosluklari temizle
    temiz_adlar = [
        ad.replace("\ufeff", "").strip()
        for ad in veri.columns
    ]

    if len(temiz_adlar) != len(set(temiz_adlar)):
        raise RuntimeError("Tekrar eden sutun adi var!")

    veri = veri.toDF(*temiz_adlar)

    print("Duzeltilmis sutunlar:", veri.columns)

    # 3. Gerekli sutunlari sec
    veri = veri.select(
        F.col("magaza_id")
        .cast("long")
        .alias("magaza_id"),

        F.col("olay_sayisi")
        .cast("long")
        .alias("olay_sayisi")
    )

    # 4. Verileri kontrol et
    satirlar = veri.collect()

    if len(satirlar) != 20:
        raise RuntimeError("Magaza sayisi hatali!")

    magaza_idler = [r.magaza_id for r in satirlar]

    if len(set(magaza_idler)) != 20:
        raise RuntimeError("Tekrar eden magaza ID var!")

    if any(
        r.magaza_id is None
        or r.olay_sayisi is None
        or r.olay_sayisi < 0
        for r in satirlar
    ):
        raise RuntimeError("Gecersiz veri bulundu!")

    toplam = sum(r.olay_sayisi for r in satirlar)

    if toplam != 2811833:
        raise RuntimeError("Toplam olay sayisi hatali!")

    print("Magaza sayisi:", len(satirlar))
    print("Toplam olay:", toplam)

    # 5. Onceki gercek 8-partition sonucu
    beklenen_8 = [
        301479,
        301361,
        300957,
        401941,
        601741,
        503102,
        200362,
        200890
    ]

    # 6. Farkli partition sayilarini dene
    partition_sayilari = [4, 8, 12, 16, 20, 32]

    sonuclar = []

    for n in partition_sayilari:

        # Spark hash fonksiyonuyla bolum hesapla
        dagitim = veri.withColumn(
            "partition_id",
            F.pmod(
                F.hash(F.col("magaza_id")),
                F.lit(n)
            )
        )

        # Her bolumdeki toplam olay sayisi
        gruplar = (
            dagitim
            .groupBy("partition_id")
            .agg(
                F.sum("olay_sayisi").alias("toplam")
            )
            .collect()
        )

        sayilar = {
            r.partition_id: r.toplam
            for r in gruplar
        }

        # Bos partition varsa sifir olarak ekle
        yukler = [
            sayilar.get(i, 0)
            for i in range(n)
        ]

        # Toplam kayit kontrolu
        if sum(yukler) != toplam:
            raise RuntimeError(
                "Partition toplam sayisi hatali!"
            )

        # 8 partition sonucunu gercek olcumle karsilastir
        if n == 8:

            print("\n=== 8 PARTITION DOGRULAMA ===")

            for i in range(8):
                print(
                    "Partition:", i,
                    "| Gercek:", beklenen_8[i],
                    "| Hesaplanan:", yukler[i]
                )

            if yukler != beklenen_8:
                raise RuntimeError(
                    "Hash modeli gercek 8-partition "
                    "olcumuyle eslesmedi! "
                    "Sonuclar kullanilmamali."
                )

            print("8 partition dogrulamasi BASARILI!")

        # 7. Dagilim metriklerini hesapla
        ortalama = toplam / n
        en_buyuk = max(yukler)
        en_kucuk = min(yukler)

        aktif = sum(
            1 for sayi in yukler
            if sayi > 0
        )

        max_ortalama = en_buyuk / ortalama

        if en_kucuk > 0:
            max_min = round(en_buyuk / en_kucuk, 2)
        else:
            max_min = None

        print("\n=== PARTITION SAYISI:", n, "===")

        print("Aktif partition:", aktif)
        print("Toplam olay:", toplam)
        print("Ortalama:", round(ortalama, 2))
        print("En buyuk:", en_buyuk)
        print("En kucuk:", en_kucuk)
        print("Max / Ortalama:", round(max_ortalama, 2))
        print("Max / Min:", max_min)

        # 8. Her partition sonucunu sakla
        for i, sayi in enumerate(yukler):

            pay = 100 * sayi / toplam

            print(
                "Partition:", i,
                "| Olay:", sayi,
                "| Pay %:", round(pay, 2)
            )

            sonuclar.append([
                n,
                i,
                sayi,
                round(pay, 2)
            ])

    # 9. Sonuclari CSV dosyasina kaydet
    with open(
        hedef,
        "x",
        newline="",
        encoding="utf-8"
    ) as dosya:

        yazici = csv.writer(dosya)

        yazici.writerow([
            "partition_sayisi",
            "partition_id",
            "olay_sayisi",
            "pay_yuzde"
        ])

        yazici.writerows(sonuclar)

    print("\nOlcumler kaydedildi.")
    print("SONUC: BASARILI")

finally:
    spark.stop()
