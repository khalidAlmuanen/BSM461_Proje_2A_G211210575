# -*- coding: utf-8 -*-
"""Z10: 3.000.000 ham JSONL kaydinda eksik alan, bos deger ve tekrar sayimi (salt-okunur)."""
import argparse
import csv
import json
import sys
from collections import Counter
from pathlib import Path

ap = argparse.ArgumentParser(description="Z10 ham JSONL veri kalitesi sayimi.")
ap.add_argument("--cikti-dizin", default=None, help="CSV cikti dizini (varsayilan: tarihi kanit korunur)")
args = ap.parse_args()

tarihi_csv = Path("/kit/kanit/z10_veri_kalitesi.csv")
if args.cikti_dizin:
    cikti_csv = Path(args.cikti_dizin) / "z10_veri_kalitesi.csv"
elif tarihi_csv.exists():
    cikti_csv = Path("/kit/kanit/yeniden_calistirma/z10_veri_kalitesi.csv")
    print("Tarihi kanit korundu; yeni cikti yazilacak:", cikti_csv)
else:
    cikti_csv = tarihi_csv
cikti_csv.parent.mkdir(parents=True, exist_ok=True)

sys.path.insert(0, "/kit/araclar")
from ortak import s3

ALANLAR = ["olay_zamani", "siparis_id", "magaza_id", "urun_id", "adet", "birim_fiyat", "tur"]

istemci = s3()
sayfalar = istemci.get_paginator("list_objects_v2").paginate(Bucket="ham", Prefix="satis/")
dosyalar = [o["Key"] for s in sayfalar for o in s.get("Contents", []) if o["Key"].endswith(".jsonl")]

toplam = 0
eksik_alan_sayaci = Counter()
null_deger_sayaci = Counter()
kirli_kayit = 0
satir_tekrar = 0
tur_sayaci = Counter()
gorulen_satirlar = set()

for anahtar in sorted(dosyalar):
    govde = istemci.get_object(Bucket="ham", Key=anahtar)["Body"]
    for ham_satir in govde.iter_lines():
        if not ham_satir:
            continue
        toplam += 1
        s = ham_satir.decode("utf-8")
        if s in gorulen_satirlar:
            satir_tekrar += 1
        else:
            gorulen_satirlar.add(s)
        kayit = json.loads(s)
        bozuk = False
        for alan in ALANLAR:
            if alan not in kayit:
                eksik_alan_sayaci[alan] += 1
                bozuk = True
            elif kayit[alan] is None:
                null_deger_sayaci[alan] += 1
                bozuk = True
        if bozuk:
            kirli_kayit += 1
        tur_sayaci[str(kayit.get("tur", "EKSIK_VEYA_NULL"))] += 1

print("=== Z10 HAM VERI KALITESI SAYIMI (s3://ham/satis/) ===")
print(f"Dosya sayisi       : {len(dosyalar)}")
print(f"Toplam ham kayit   : {toplam:,}")
print(f"Birebir tekrar     : {satir_tekrar:,} (%{100*satir_tekrar/toplam:.4f})")
print(f"Tekil ham kayit    : {toplam - satir_tekrar:,}")
print(f"Kirli kayit (toplam): {kirli_kayit:,} (%{100*kirli_kayit/toplam:.4f})")
print("\nAlan bazinda eksik ve null sayilari:")
for alan in ALANLAR:
    print(f"  {alan:12s} -> eksik: {eksik_alan_sayaci[alan]:4d} | null: {null_deger_sayaci[alan]:4d}")
print("\nTur dagilimi:")
for t, c in tur_sayaci.most_common():
    print(f"  {t:18s}: {c:,}")

with open(cikti_csv, "w", newline="", encoding="utf-8") as f:
    w = csv.writer(f)
    w.writerow(["metrik", "deger", "oran_yuzde", "aciklama"])
    w.writerow(["toplam_ham_kayit", toplam, 100.0, f"{len(dosyalar)} JSONL dosyasi (s3://ham/satis/)"])
    w.writerow(["birebir_tekrar_kayit", satir_tekrar, round(100 * satir_tekrar / toplam, 4), "dropDuplicates ile ayiklanan birebir kopya"])
    w.writerow(["tekil_ham_kayit", toplam - satir_tekrar, round(100 * (toplam - satir_tekrar) / toplam, 4), "Tekrarlar cikarildiktan sonraki kayit"])
    w.writerow(["kirli_kayit_toplam", kirli_kayit, round(100 * kirli_kayit / toplam, 4), "En az bir alani eksik veya null olan kayit"])
    for alan in ALANLAR:
        if eksik_alan_sayaci[alan] or null_deger_sayaci[alan]:
            w.writerow([f"eksik_{alan}", eksik_alan_sayaci[alan], round(100 * eksik_alan_sayaci[alan] / toplam, 4), f"{alan} anahtari hic olmayan kayit"])
            w.writerow([f"null_{alan}", null_deger_sayaci[alan], round(100 * null_deger_sayaci[alan] / toplam, 4), f"{alan} degeri null olan kayit"])
print("\nKaydedildi:", cikti_csv)
