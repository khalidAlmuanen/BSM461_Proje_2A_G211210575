# -*- coding: utf-8 -*-
"""Z6 gecikme olcumu + Z9 pano. Calistir:
docker compose exec araclar python analiz/servis_ve_pano.py --sorgu 1000 [--yenile 30]"""
import argparse
import time
from datetime import datetime, timedelta
import numpy as np
import pandas as pd
import pymongo
import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt

ap = argparse.ArgumentParser()
ap.add_argument("--sorgu", type=int, default=1000)
ap.add_argument("--yenile", type=int, default=0, help=">0: panoyu her N sn yeniden ciz (Ctrl+C ile dur)")
ap.add_argument("--esik", type=int, default=20)
ap.add_argument("--pencere-dk", type=int, default=60, help="akis isindeki pencere boyu (dk)")
ap.add_argument("--kayma-dk", type=int, default=5, help="akis isindeki kayma (dk)")
a = ap.parse_args()

db = pymongo.MongoClient("mongodb://mongo:27017/")["bsm461_satis"]
db["stok_durumu"].create_index([("kritik_mi", 1), ("mevcut_stok", 1)])
db["saatlik_ciro"].create_index([("magaza_id", 1), ("pencere_baslangic", -1)])
db["saatlik_ciro"].create_index([("pencere_baslangic", -1)])

print(f"Belge sayilari: stok_durumu={db['stok_durumu'].count_documents({})}, "
      f"saatlik_ciro={db['saatlik_ciro'].count_documents({})}")
print("Indeksler:", list(db["stok_durumu"].index_information()), list(db["saatlik_ciro"].index_information()))

FMT = "%Y-%m-%d %H:%M:%S"


def son_saat_ciro():
    """'Son bir saat' = bitisi en yeni baslangica (M) esit olan TAM pencere: baslangic = M - (pencere - kayma).
    Kayan pencerede en yeni pencere yalnizca son kaymayi kapsar, son saati degil. Bulunamazsa en yeni pencere."""
    en_yeni = list(db["saatlik_ciro"].find({}, {"pencere_baslangic": 1}).sort("pencere_baslangic", -1).limit(1))
    if not en_yeni:
        return []
    m = en_yeni[0]["pencere_baslangic"]
    hedef = (datetime.strptime(m, FMT) - timedelta(minutes=a.pencere_dk - a.kayma_dk)).strftime(FMT)
    sonuc = list(db["saatlik_ciro"].find({"pencere_baslangic": hedef}))
    return sonuc or list(db["saatlik_ciro"].find({"pencere_baslangic": m}))


ornek = db["stok_durumu"].find_one() or {}

SORGULAR = {
    "kritik_stok_listesi": lambda: list(db["stok_durumu"].find({"kritik_mi": True}).sort("mevcut_stok", 1).limit(20)),
    "magaza_son_saat_ciro": son_saat_ciro,
    "tek_magaza_urun": lambda: db["stok_durumu"].find_one({"_id": ornek.get("_id", "1_1")}),
}

# Z6: her sorgu ayri olculur (erisim deseni tablosu icin)
for ad, fn in SORGULAR.items():
    ms = []
    for _ in range(a.sorgu):
        t0 = time.perf_counter()
        fn()
        ms.append((time.perf_counter() - t0) * 1000)
    p50, p95, p99 = (np.percentile(ms, p) for p in (50, 95, 99))
    print(f"{ad:<22} p50={p50:.2f} ms  p95={p95:.2f} ms  p99={p99:.2f} ms  (sinir <= 200 ms, {a.sorgu} tekrar)")
    print(f"CSV: Z6,{ad}_p99,{p99:.2f},ms,{a.sorgu} sorgu; belge sayisi yukarida")


def pano_ciz():
    kritik = pd.DataFrame(SORGULAR["kritik_stok_listesi"]())
    ciro = pd.DataFrame(SORGULAR["magaza_son_saat_ciro"]())
    fig, ax = plt.subplots(1, 2, figsize=(14, 5))
    if not kritik.empty:
        kritik["etiket"] = "M" + kritik["magaza_id"].astype(str) + "-U" + kritik["urun_id"].astype(str)
        ax[0].barh(kritik["etiket"], kritik["mevcut_stok"], color="#d9534f")
        ax[0].axvline(a.esik, color="black", linestyle="--", label=f"Kritik esik ({a.esik})")
        ax[0].set_title("Kritik stok (en dusuk 20)")
        ax[0].set_xlabel("Mevcut stok (adet)")
        ax[0].legend()
    else:
        ax[0].set_title("Kritik stok (veri yok)")
    if not ciro.empty:
        ciro = ciro.sort_values("net_satis_cirosu", ascending=False).head(10)
        ax[1].bar(ciro["magaza_id"].astype(str), ciro["net_satis_cirosu"], color="#0275d8")
        ax[1].set_title("Magaza bazinda son saat net ciro (ilk 10)")
        ax[1].set_xlabel("Magaza ID")
        ax[1].set_ylabel("Net ciro (TL)")
    else:
        ax[1].set_title("Ciro (veri yok)")
    plt.tight_layout()
    plt.savefig("/kit/kanit/z9_pano.png", dpi=150)
    plt.close(fig)
    print("Pano kaydedildi: kanit/z9_pano.png", time.strftime("%H:%M:%S"))


pano_ciz()
while a.yenile > 0:
    time.sleep(a.yenile)
    pano_ciz()