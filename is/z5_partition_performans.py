
import csv
import time
import statistics
from pathlib import Path

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

cikti = Path("/kit/kanit/z5_partition_performans.csv")
strateji = Path("/kit/kanit/z5_partition_strateji.csv")

if cikti.exists():
    raise SystemExit("Olcum dosyasi zaten var!")

if not strateji.exists():
    raise SystemExit("Strateji CSV dosyasi bulunamadi!")

# Onceki hash modelinin sonuclarini oku
beklenen = {}

with open(strateji, newline="", encoding="utf-8-sig") as dosya:
    okuyucu = csv.DictReader(dosya)

    for satir in okuyucu:
        n = int(satir["partition_sayisi"])
        bolum = int(satir["partition_id"])
        sayi = int(satir["olay_sayisi"])
        beklenen[(n, bolum)] = sayi

spark = (
    SparkSession.builder
    .appName("Z5PartitionPerformans")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("ERROR")

try:
    spark.conf.set("spark.sql.adaptive.enabled", "false")
    spark.conf.set("spark.sql.shuffle.partitions", "8")

    olaylar = (
        spark.read.parquet("s3a://islenmis/satis/")
        .filter(
            F.col("tur").isin("satis", "iade")
            & F.col("magaza_id").isNotNull()
            & F.col("adet").isNotNull()
            & (F.col("adet") > 0)
        )
        .select(
            F.col("magaza_id").cast("long").alias("magaza_id"),
            "tur",
            "adet"
        )
    )

    print("\n=== Z5 PARTITION PERFORMANS ===")

    # Ilk okuma ve kayit kontrolu
    toplam = olaylar.count()

    if toplam != 2811833:
        raise RuntimeError("Toplam olay sayisi hatali!")

    print("Toplam olay:", toplam)

    sonuclar = []
    referans_adet = None
    referans_satis = None

    # Sirayi degistirerek uc tekrar yap
    siralar = [
        [4, 8, 20],
        [20, 8, 4],
        [8, 4, 20]
    ]

    for tekrar, sira in enumerate(siralar, start=1):
        for n in sira:

            # Her deneyde ayni giris kullaniliyor
            bolumlenmis = olaylar.repartition(
                n, "magaza_id"
            )

            sorgu = (
                bolumlenmis
                .withColumn(
                    "bolum_id",
                    F.spark_partition_id()
                )
                .groupBy("bolum_id")
                .agg(
                    F.count("*").alias("olay_sayisi"),
                    F.sum("adet").alias("adet_toplami"),
                    F.sum(
                        F.when(
                            F.col("tur") == "satis", 1
                        ).otherwise(0)
                    ).alias("satis_olayi")
                )
            )

            baslangic = time.perf_counter()
            satirlar = sorgu.collect()
            sure = time.perf_counter() - baslangic

            dagilim = {
                r.bolum_id: r.olay_sayisi
                for r in satirlar
            }

            # Gercek dagilim, hash modeliyle ayni olmali
            for i in range(n):
                gercek = dagilim.get(i, 0)
                model = beklenen.get((n, i))

                if model is None or gercek != model:
                    raise RuntimeError(
                        "Partition dagilimi eslesmedi! "
                        f"n={n}, bolum={i}, "
                        f"gercek={gercek}, model={model}"
                    )

            kayit = sum(r.olay_sayisi for r in satirlar)
            adet = sum(r.adet_toplami for r in satirlar)
            satis = sum(r.satis_olayi for r in satirlar)

            if kayit != toplam:
                raise RuntimeError("Kayit sayisi degisti!")

            if referans_adet is None:
                referans_adet = adet
                referans_satis = satis
            elif (
                adet != referans_adet
                or satis != referans_satis
            ):
                raise RuntimeError("Sorgu sonucu degisti!")

            sonuclar.append([
                n,
                tekrar,
                round(sure, 3),
                kayit,
                adet,
                satis
            ])

            print(
                "Partition:", n,
                "| Tekrar:", tekrar,
                "| Sure:", round(sure, 3), "s",
                "| Kontrol: OK"
            )

    print("\n=== OZET ===")

    for n in [4, 8, 20]:
        sureler = [
            r[2] for r in sonuclar if r[0] == n
        ]

        print(
            "Partition:", n,
            "| Ortalama:",
            round(statistics.mean(sureler), 3),
            "| Medyan:",
            round(statistics.median(sureler), 3)
        )

    # Sadece butun kontroller basariliysa kaydet
    with open(
        cikti, "x", newline="", encoding="utf-8"
    ) as dosya:

        yazici = csv.writer(dosya)
        yazici.writerow([
            "partition_sayisi",
            "tekrar",
            "sure_s",
            "olay_sayisi",
            "adet_toplami",
            "satis_olayi"
        ])
        yazici.writerows(sonuclar)

    print("\nTum sonuclar dogrulandi.")
    print("SONUC: BASARILI")

finally:
    spark.stop()