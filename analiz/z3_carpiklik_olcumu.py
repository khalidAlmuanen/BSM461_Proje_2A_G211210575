# -*- coding: utf-8 -*-
"""Z3 — Bolumleme, Tekrar Sayimi ve Sicak Nokta (Hotspot) Once/Sonra Olcumu.

1. Ham veride birebir tekrar sayisini (tum 7 alan) hesaplar; siparis_id+tur
   anahtarinin neden tek basina benzersiz olmadigini raporlar.
2. Aday anahtarlar (urun_id, magaza_id) icin ayni 8 bolumde (ve Kafka 6 bolumde)
   en dolu / ortalama carpiklik oranini olcer.
3. Sicak nokta cozumu olarak:
   - Bilesik anahtar: (magaza_id, urun_id)
   - Tuzlama (salting): urun_id + salt(0..7)
   uygular ve ayni 8 bolumde once/sonra dagilimi olcer.
4. Iki asamali toplulastirma (tuzlu ara toplam -> nihai urun toplami) ile
   toplam satis adedi, iade adedi ve net cironun degismedigini dogrular.
"""
import argparse
import csv
from pathlib import Path
from pyspark.sql import SparkSession, functions as F

ap = argparse.ArgumentParser(description="Z3 carpiklik ve sicak nokta (tuzlama) once/sonra olcumu.")
ap.add_argument("--ham-yol", default="s3a://ham/satis/", help="Ham JSONL S3 yolu")
ap.add_argument("--temiz-yol", default="s3a://islenmis/satis/", help="Temiz Parquet S3 yolu")
ap.add_argument("--bolum", type=int, default=8, help="Karsilastirma bolum sayisi (varsayilan: 8)")
ap.add_argument("--cikti-dizin", default="/kit/kanit/yeniden_calistirma", help="CSV cikti dizini")
args = ap.parse_args()

cikti_dizin = Path(args.cikti_dizin)
cikti_dizin.mkdir(parents=True, exist_ok=True)
cikti_csv = cikti_dizin / "z3_tuzlama_olcumu.csv"

spark = (
    SparkSession.builder
    .appName("Z3-Carpiklik-ve-Tuzlama-Once-Sonra")
    .getOrCreate()
)
spark.sparkContext.setLogLevel("WARN")


def bolum_carpikligi_olc(df, anahtar_ifade, bolum_sayisi, etiket):
    dagilim = (
        df.withColumn("_bolum", F.pmod(F.abs(F.hash(anahtar_ifade)), F.lit(bolum_sayisi)))
          .groupBy("_bolum")
          .count()
          .collect()
    )
    sayim_haritasi = {int(r["_bolum"]): int(r["count"]) for r in dagilim}
    sayilar = [sayim_haritasi.get(i, 0) for i in range(bolum_sayisi)]
    toplam = sum(sayilar)
    ort = toplam / bolum_sayisi if bolum_sayisi else 0.0
    en_dolu = max(sayilar) if sayilar else 0
    en_az = min(sayilar) if sayilar else 0
    oran = round(en_dolu / ort, 4) if ort > 0 else 0.0
    print(
        f"[{etiket}] bolum={bolum_sayisi} | toplam={toplam:,} | "
        f"en_dolu={en_dolu:,} | en_az={en_az:,} | ort={ort:,.1f} | "
        f"en_dolu/ort={oran:.2f}x"
    )
    return {
        "strateji": etiket,
        "bolum_sayisi": bolum_sayisi,
        "toplam_kayit": toplam,
        "en_dolu_bolum": en_dolu,
        "en_az_bolum": en_az,
        "ortalama_bolum": round(ort, 2),
        "carpiklik_orani": oran,
        "bolum_dagilimi": ";".join(str(x) for x in sayilar),
    }


try:
    # 1. Ham veride birebir tekrar (dogru anahtar: tum 7 alan)
    ham_df = spark.read.json(args.ham_yol)
    ham_toplam = ham_df.count()
    birebir_tekil = ham_df.dropDuplicates().count()
    birebir_tekrar = ham_toplam - birebir_tekil
    print(
        f"Ham kayit: {ham_toplam:,} | Birebir tekil: {birebir_tekil:,} | "
        f"Birebir tekrar: {birebir_tekrar:,} (%{100 * birebir_tekrar / ham_toplam:.4f})"
    )

    # 2. Temiz Parquet uzerinde sicak nokta (hotspot) once/sonra karsilastirmasi
    temiz = (
        spark.read.parquet(args.temiz_yol)
        .filter(
            F.col("tur").isin("satis", "iade")
            & F.col("urun_id").isNotNull()
            & F.col("magaza_id").isNotNull()
            & F.col("adet").isNotNull()
            & (F.col("adet") > 0)
            & F.col("birim_fiyat").isNotNull()
            & (F.col("birim_fiyat") > 0)
        )
    )

    sonuclar = []
    # Once: ham aday anahtarlar (ayni bolum sayisi = args.bolum)
    sonuclar.append(bolum_carpikligi_olc(temiz, F.col("urun_id"), args.bolum, "once_urun_id"))
    sonuclar.append(bolum_carpikligi_olc(temiz, F.col("magaza_id"), args.bolum, "once_magaza_id"))
    # Kafka karsilastirmasi (6 bolum)
    sonuclar.append(bolum_carpikligi_olc(temiz, F.col("urun_id"), 6, "once_urun_id_kafka_6p"))

    # Sonra 1: Bilesik anahtar (magaza_id + urun_id)
    bilesik_ifade = F.concat_ws("_", F.col("magaza_id"), F.col("urun_id"))
    sonuclar.append(bolum_carpikligi_olc(temiz, bilesik_ifade, args.bolum, "sonra_bilesik_magaza_urun"))

    # Sonra 2: Deterministik tuzlama (urun_id + salt 0..(bolum-1))
    tuz = F.pmod(F.abs(F.hash(F.col("siparis_id"), F.col("olay_zamani"), F.col("magaza_id"))), F.lit(args.bolum))
    tuzlu_df = temiz.withColumn("tuzlu_urun_anahtar", F.concat_ws("_", F.col("urun_id"), tuz))
    sonuclar.append(bolum_carpikligi_olc(tuzlu_df, F.col("tuzlu_urun_anahtar"), args.bolum, "sonra_tuzlu_urun_id"))

    # 3. Finansal ve miktar degismezlik dogrulamasi (Once vs Tuzlu 2-asamali toplulastirma)
    once_ozet = (
        temiz.groupBy("urun_id")
        .agg(
            F.count("*").alias("olay"),
            F.sum(F.when(F.col("tur") == "satis", F.col("adet")).otherwise(0)).alias("satis_adet"),
            F.sum(F.when(F.col("tur") == "iade", F.col("adet")).otherwise(0)).alias("iade_adet"),
            F.round(
                F.sum(
                    F.when(F.col("tur") == "satis", F.col("adet") * F.col("birim_fiyat"))
                     .when(F.col("tur") == "iade", -F.col("adet") * F.col("birim_fiyat"))
                     .otherwise(0.0)
                ),
                2,
            ).alias("net_ciro"),
        )
    )
    once_toplam = once_ozet.agg(
        F.sum("olay").alias("olay"),
        F.sum("satis_adet").alias("satis_adet"),
        F.sum("iade_adet").alias("iade_adet"),
        F.round(F.sum("net_ciro"), 2).alias("net_ciro"),
    ).first()

    sonra_ara = (
        tuzlu_df.groupBy("urun_id", "tuzlu_urun_anahtar")
        .agg(
            F.count("*").alias("olay"),
            F.sum(F.when(F.col("tur") == "satis", F.col("adet")).otherwise(0)).alias("satis_adet"),
            F.sum(F.when(F.col("tur") == "iade", F.col("adet")).otherwise(0)).alias("iade_adet"),
            F.sum(
                F.when(F.col("tur") == "satis", F.col("adet") * F.col("birim_fiyat"))
                 .when(F.col("tur") == "iade", -F.col("adet") * F.col("birim_fiyat"))
                 .otherwise(0.0)
            ).alias("net_ciro"),
        )
    )
    sonra_toplam = (
        sonra_ara.groupBy("urun_id")
        .agg(
            F.sum("olay").alias("olay"),
            F.sum("satis_adet").alias("satis_adet"),
            F.sum("iade_adet").alias("iade_adet"),
            F.round(F.sum("net_ciro"), 2).alias("net_ciro"),
        )
        .agg(
            F.sum("olay").alias("olay"),
            F.sum("satis_adet").alias("satis_adet"),
            F.sum("iade_adet").alias("iade_adet"),
            F.round(F.sum("net_ciro"), 2).alias("net_ciro"),
        )
        .first()
    )

    if (
        int(once_toplam["olay"]) != int(sonra_toplam["olay"])
        or int(once_toplam["satis_adet"]) != int(sonra_toplam["satis_adet"])
        or int(once_toplam["iade_adet"]) != int(sonra_toplam["iade_adet"])
        or abs(float(once_toplam["net_ciro"]) - float(sonra_toplam["net_ciro"])) > 0.05
    ):
        raise RuntimeError(
            f"Tuzlama sonuc degismezligi bozuldu! Once={once_toplam} vs Sonra={sonra_toplam}"
        )

    print(
        f"Degismezlik kontrolu OK: olay={int(once_toplam['olay']):,} | "
        f"satis_adet={int(once_toplam['satis_adet']):,} | "
        f"iade_adet={int(once_toplam['iade_adet']):,} | "
        f"net_ciro={float(once_toplam['net_ciro']):,.2f} TL"
    )

    with open(cikti_csv, "w", newline="", encoding="utf-8") as f:
        w = csv.DictWriter(
            f,
            fieldnames=[
                "strateji", "bolum_sayisi", "toplam_kayit", "en_dolu_bolum",
                "en_az_bolum", "ortalama_bolum", "carpiklik_orani", "bolum_dagilimi",
            ],
        )
        w.writeheader()
        w.writerows(sonuclar)
    print("Kaydedildi:", cikti_csv)
finally:
    spark.stop()
