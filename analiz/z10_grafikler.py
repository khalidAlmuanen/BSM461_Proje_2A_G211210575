# -*- coding: utf-8 -*-
"""Z10: Iki toplu (Batch) sorusu icin gercek verilerden grafik uretimi."""
import argparse
from pathlib import Path
import pandas as pd
import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt

ap = argparse.ArgumentParser(description="Z10 Batch grafikleri uretimi.")
ap.add_argument("--girdi-dizin", default="/kit/kanit", help="Batch CSV girdi dizini")
ap.add_argument("--cikti-dizin", default=None, help="PNG cikti dizini (varsayilan: tarihi kanit korunur)")
args = ap.parse_args()

KANIT = Path(args.girdi_dizin)
if args.cikti_dizin:
    CIKTI = Path(args.cikti_dizin)
elif (Path("/kit/kanit/z10_batch1_urun_kategori.png").exists()
      or Path("/kit/kanit/z10_batch2_iade_oranlari.png").exists()):
    CIKTI = Path("/kit/kanit/yeniden_calistirma")
    print("Tarihi grafikler korundu; yeni cikti dizini:", CIKTI)
else:
    CIKTI = Path("/kit/kanit")
CIKTI.mkdir(parents=True, exist_ok=True)

# 1. Batch 1: En cok satilan 10 urun ve kategori bazinda satislar
top10 = pd.read_csv(KANIT / "z5_batch1_top10.csv")
kat = pd.read_csv(KANIT / "z5_batch1_kategori.csv")
top10.columns = [c.strip() for c in top10.columns]
kat.columns = [c.strip() for c in kat.columns]
kat["kategori"] = kat["kategori"].astype(str).str.strip()
top10["kategori"] = top10["kategori"].astype(str).str.strip()

fig, axes = plt.subplots(1, 2, figsize=(14, 5.2))

# Sol: Top 10 urun
etiketler = [f"U{int(r.urun_id)} ({r.kategori})" for r in top10.itertuples()]
axes[0].barh(etiketler[::-1], (top10["toplam_adet"].values[::-1] / 1e6), color="#1f77b4")
axes[0].set_title("Son 14 Gunde En Cok Satilan 10 Urun")
axes[0].set_xlabel("Toplam Satis Adedi (Milyon)")
axes[0].grid(axis="x", linestyle="--", alpha=0.4)
for idx, val in enumerate(top10["toplam_adet"].values[::-1]):
    axes[0].text(val / 1e6 + 0.02, idx, f"{val:,}".replace(",", "."), va="center", fontsize=8)
axes[0].set_xlim(0, top10["toplam_adet"].max() / 1e6 * 1.25)

# Sag: Kategori bazinda satis
axes[1].bar(kat["kategori"], kat["toplam_adet"] / 1e6, color="#2ca02c")
axes[1].set_title("Kategorilere Gore Toplam Satis Adedi (14 Gun)")
axes[1].set_ylabel("Toplam Satis Adedi (Milyon)")
axes[1].tick_params(axis="x", rotation=30)
axes[1].grid(axis="y", linestyle="--", alpha=0.4)
for idx, val in enumerate(kat["toplam_adet"].values):
    axes[1].text(idx, val / 1e6 + 0.04, f"{val/1e6:.2f}M", ha="center", fontsize=8)
axes[1].set_ylim(0, kat["toplam_adet"].max() / 1e6 * 1.15)

plt.tight_layout()
out1 = CIKTI / "z10_batch1_urun_kategori.png"
plt.savefig(out1, dpi=150)
plt.close()

# 2. Batch 2: Magazalara gore iade oranlari
iade = pd.read_csv(KANIT / "z5_batch2_iade_oranlari.csv")
iade.columns = [c.strip() for c in iade.columns]
iade["sehir"] = iade["sehir"].astype(str).str.strip()
iade = iade.sort_values("iade_orani_yuzde", ascending=False)

ort_iade = (iade["iade_adedi"].sum() * 100.0) / iade["satis_adedi"].sum()

fig, ax = plt.subplots(figsize=(13, 5.2))
etiket_m = [f"M{int(r.magaza_id)}\n({r.sehir})" for r in iade.itertuples()]
renkler = ["#d9534f" if v >= ort_iade else "#337ab7" for v in iade["iade_orani_yuzde"]]
ax.bar(etiket_m, iade["iade_orani_yuzde"], color=renkler)
ax.axhline(ort_iade, color="black", linestyle="--", linewidth=1.2,
           label=f"Agirlikli Ortalama (%{ort_iade:.3f})")
ax.set_title("Magazalara Gore Iade Oranlari (14 Gun, Adet Bazinda)")
ax.set_ylabel("Iade Orani (%)")
ax.set_ylim(4.0, 4.75)
ax.tick_params(axis="x", rotation=45, labelsize=8)
ax.grid(axis="y", linestyle="--", alpha=0.4)
ax.legend()

plt.tight_layout()
out2 = CIKTI / "z10_batch2_iade_oranlari.png"
plt.savefig(out2, dpi=150)
plt.close()

toplam_satis = int(kat["toplam_adet"].sum())
en_cok_u = top10.iloc[0]
en_cok_k = kat.iloc[0]
en_yuksek_m = iade.iloc[0]
en_dusuk_m = iade.iloc[-1]

print(f"Grafik 1 kaydedildi: {out1}")
print(f"Bulgu 1: 14 gunde toplam {toplam_satis:,} adet satisin %{100*en_cok_k.toplam_adet/toplam_satis:.1f}'i '{en_cok_k.kategori}' kategorisinden ({int(en_cok_k.toplam_adet):,} adet) ve tek basina %{100*en_cok_u.toplam_adet/toplam_satis:.1f}'i Urun {int(en_cok_u.urun_id)}'den ({int(en_cok_u.toplam_adet):,} adet) gelmistir (Zipf carpikligi).")
print(f"Grafik 2 kaydedildi: {out2}")
print(f"Bulgu 2: 20 magazada agirlikli ortalama iade orani %{ort_iade:.3f} olup, en yuksek oran Magaza {int(en_yuksek_m.magaza_id)} ({en_yuksek_m.sehir}, %{en_yuksek_m.iade_orani_yuzde:.3f}) ve en dusuk oran Magaza {int(en_dusuk_m.magaza_id)} ({en_dusuk_m.sehir}, %{en_dusuk_m.iade_orani_yuzde:.3f}) arasinda 0,278 puanlik dar bir aralikta degismektedir.")
