# -*- coding: utf-8 -*-
import argparse
import time
import numpy as np
import pandas as pd
import pymongo
import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt

ap = argparse.ArgumentParser()
ap.add_argument("--db", default="bsm461_satis", help="MongoDB veritabani adi")
ap.add_argument("--cikti", default="/kit/kanit/z9_pano.png", help="Pano gorseli cikti yolu")
a = ap.parse_args()

client = pymongo.MongoClient("mongodb://mongo:27017/")
db = client[a.db]

# Z6: Erisim desenlerine uygun indeksleri olustur
db["stok_durumu"].create_index([("kritik_mi", 1), ("mevcut_stok", 1)])
db["stok_durumu"].create_index([("magaza_id", 1), ("urun_id", 1)], unique=True)
db["saatlik_ciro"].create_index([("net_satis_cirosu", -1)])
db["saatlik_ciro"].create_index([("magaza_id", 1), ("pencere_baslangic", 1)])

stok_toplam = db["stok_durumu"].count_documents({})
stok_kritik = db["stok_durumu"].count_documents({"kritik_mi": True})
stok_magaza = len(db["stok_durumu"].distinct("magaza_id"))
ciro_toplam = db["saatlik_ciro"].count_documents({})
print(f"Koleksiyon Ozeti -> stok_durumu: {stok_toplam} belge ({stok_magaza} magaza, {stok_kritik} kritik) | saatlik_ciro: {ciro_toplam} belge")

if stok_toplam == 0 or ciro_toplam == 0:
    client.close()
    raise SystemExit("HATA: MongoDB koleksiyonlari bos! Once akis isini --cikti mongo ile calistirin.")

# Indeks kullanimini (IXSCAN) dogrula
plan_stok = db["stok_durumu"].find({"kritik_mi": True}).sort("mevcut_stok", 1).limit(20).explain()
plan_ciro = db["saatlik_ciro"].find().sort("net_satis_cirosu", -1).limit(10).explain()
print("Stok sorgu plani winningPlan stage:", plan_stok["queryPlanner"]["winningPlan"].get("stage"))
print("Ciro sorgu plani winningPlan stage:", plan_ciro["queryPlanner"]["winningPlan"].get("stage"))

# 1. Z6 Servis Deposu Erisim Deseni ve p99 Gecikme Olcumu (1000 sorgu)
sureler_ms = []
for _ in range(1000):
    t0 = time.perf_counter()
    _ = list(db["stok_durumu"].find({"kritik_mi": True}).sort("mevcut_stok", 1).limit(20))
    _ = list(db["saatlik_ciro"].find().sort("net_satis_cirosu", -1).limit(10))
    sureler_ms.append((time.perf_counter() - t0) * 1000)

p50 = np.percentile(sureler_ms, 50)
p95 = np.percentile(sureler_ms, 95)
p99 = np.percentile(sureler_ms, 99)
print(f"MongoDB Sorgu Gecikmesi -> p50: {p50:.2f} ms | p95: {p95:.2f} ms | p99: {p99:.2f} ms (Sinir: <= 200 ms)")

# 2. Z9 Pano Gorsellestirme (Kritik Stoklar + Magaza Saatlik Ciro)
kritik_df = pd.DataFrame(list(db["stok_durumu"].find({"kritik_mi": True}).sort("mevcut_stok", 1).limit(15)))
ciro_df = pd.DataFrame(list(db["saatlik_ciro"].find()))

fig, axes = plt.subplots(1, 2, figsize=(14, 5))

# Sol Panel: Kritik Seviye Altindaki Ilk 15 Magaza-Urun
if not kritik_df.empty:
    kritik_df["etiket"] = "M" + kritik_df["magaza_id"].astype(str) + "-U" + kritik_df["urun_id"].astype(str)
    axes[0].barh(kritik_df["etiket"], kritik_df["mevcut_stok"], color="#d9534f")
    axes[0].axvline(20, color="black", linestyle="--", label="Kritik Esik (20)")
    axes[0].set_title(f"Kritik Stok Uyarisi (En Dusuk {len(kritik_df)} / {stok_kritik} Kayit)")
    axes[0].set_xlabel("Mevcut Stok Adedi")
    axes[0].legend()
else:
    axes[0].set_title("Kritik Stok Uyarisi (Henuz veri yok)")

# Sag Panel: Magaza Bazinda Net Satis Cirosu
if not ciro_df.empty:
    magaza_ozet = ciro_df.groupby("magaza_id")["net_satis_cirosu"].sum().sort_values(ascending=False).head(10)
    magaza_ozet.plot(kind="bar", ax=axes[1], color="#0275d8")
    axes[1].set_title("Magaza Bazinda Toplam Net Satis Cirosu (Top 10)")
    axes[1].set_xlabel("Magaza ID")
    axes[1].set_ylabel("Net Ciro (TL)")
else:
    axes[1].set_title("Saatlik Ciro (Henuz veri yok)")

plt.tight_layout()
plt.savefig(a.cikti, dpi=150)
print(f"Z9 pano grafigi kaydedildi: {a.cikti}")
client.close()
