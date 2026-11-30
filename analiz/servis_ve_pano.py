# -*- coding: utf-8 -*-
import time
import numpy as np
import pandas as pd
import pymongo
import matplotlib.pyplot as plt

client = pymongo.MongoClient("mongodb://mongo:27017/")
db = client["bsm461_satis"]

# 1. Z6 Servis Deposu Erisim Deseni ve p99 Gecikme Olcumu (1000 sorgu)
sureler_ms = []
for _ in range(1000):
    t0 = time.perf_counter()
    _ = list(db["stok_durumu"].find({"kritik_mi": True}).limit(20))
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
    axes[0].set_title("Kritik Stok Uyarisi (En Dusuk 15 Urun)")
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
plt.savefig("/kit/kanit/z9_pano.png", dpi=150)
print("Z9 pano grafigi kaydedildi: kanit/z9_pano.png")
client.close()
