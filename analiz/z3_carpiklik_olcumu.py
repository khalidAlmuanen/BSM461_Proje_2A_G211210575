# -*- coding: utf-8 -*-
"""Z3: tekrar sayimi ve bolum dagilimi. Calistir:
docker compose exec spark spark-submit analiz/z3_carpiklik_olcumu.py
(Kafka'nin gercek bolumleyicisi murmur2; burada Spark hash'i ile YAKLASIK simulasyon yapilir.)"""
import sys
from pyspark.sql import SparkSession, functions as F

BOLUM = int(sys.argv[1]) if len(sys.argv) > 1 else 3      # gercek konu: 3 bolum
spark = SparkSession.builder.appName("z3-carpiklik").getOrCreate()
spark.sparkContext.setLogLevel("WARN")

df = spark.read.json("s3a://ham/satis/").cache()
toplam = df.count()

# --- Tekrar sayimi ---
zorunlu = ["olay_zamani", "siparis_id", "magaza_id", "urun_id", "adet", "tur"]
temiz = df.dropna(subset=zorunlu)
kirli = toplam - temiz.count()                                   # eksik/bos alanli kayit
tam_satir_tekil = df.dropDuplicates().count()                    # birebir ayni satir
tekrar_tam = toplam - tam_satir_tekil                            # uretici 'icinde N tekrar' ile ayni olmali
anahtar_tekil = temiz.dropDuplicates(["siparis_id", "tur", "olay_zamani"]).count()
tekrar_anahtar = temiz.count() - anahtar_tekil                   # kirli olmayanlardaki tekrar
print(f"Toplam={toplam:,} | Kirli (eksik/bos)={kirli:,} | Tam satir tekrari={tekrar_tam:,} "
      f"(%{100*tekrar_tam/toplam:.3f}) | Anahtar tekrari (temiz kayitlarda)={tekrar_anahtar:,}")
print("NOT: tam satir tekrari, uretici konsolundaki 'icinde N tekrar' sayisina esit olmali; "
      "farkliysa nedenini yazin.")
print(f"CSV: Z3,tekrar_tam_satir,{tekrar_tam},adet,{toplam} kayitta birebir ayni satir")
print(f"CSV: Z3,kirli_kayit,{kirli},adet,{toplam} kayitta eksik/bos zorunlu alan")

# --- Bolum dagilimi ---
def olc(ad, ifade):
    sayim = (temiz.withColumn("bolum", F.pmod(F.hash(ifade), F.lit(BOLUM)))
                  .groupBy("bolum").count().collect())
    s = [r["count"] for r in sayim]
    oran = max(s) / (sum(s) / BOLUM)
    print(f"{ad:<32} {BOLUM} bolumde en dolu/ortalama = {oran:.3f}x  (bolum sayilari: {sorted(s)})")
    print(f"CSV: Z3,en_dolu_ort_{ad},{oran:.3f},oran,{BOLUM} bolum {temiz.count()} kayit")

for aday in ["magaza_id", "urun_id"]:
    en_buyuk = temiz.groupBy(aday).count().orderBy(F.desc("count")).first()
    print(f"En buyuk {aday} payi: %{100*en_buyuk['count']/temiz.count():.2f}")
    olc(aday, F.col(aday))
olc("magaza_id+urun_id", F.concat_ws("_", "magaza_id", "urun_id"))
# Tuzlama: stok/ciro toplamlari degismeli (toplama) oldugu icin urun bazli siralama sart degil
olc("urun_id+tuz4", F.concat_ws("_", F.col("urun_id"), F.pmod(F.hash("siparis_id"), F.lit(4))))
spark.stop()
