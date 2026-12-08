# -*- coding: utf-8 -*-
"""Z0 omurga semasi (BSM461 Proje 2A, G211210575) - sunumun ilk slayti.
Calistirma: python z0_omurga_sema.py [matplotlib_surumu]   -> kanit/z0_omurga_sema.png"""
import sys
import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt
from matplotlib.patches import FancyBboxPatch, FancyArrowPatch

mpl = sys.argv[1] if len(sys.argv) > 1 else ""
fig, ax = plt.subplots(figsize=(16, 9), dpi=200)
ax.set_xlim(0, 164); ax.set_ylim(0, 90); ax.axis("off")

R = {"giris": "#E3F2FD", "kuyruk": "#FFF3E0", "isleme": "#E8F5E9", "depo": "#F3E5F5", "sunum": "#FCE4EC", "ham": "#ECEFF1"}

def kutu(x, y, w, h, baslik, satirlar, renk):
    ax.add_patch(FancyBboxPatch((x, y), w, h, boxstyle="round,pad=0.4,rounding_size=1.5",
                                fc=renk, ec="#37474F", lw=1.4))
    ax.text(x + w / 2, y + h - 3.2, baslik, ha="center", va="top", fontsize=12, fontweight="bold", color="#1A237E")
    ax.text(x + w / 2, y + h - 8.2, "\n".join(satirlar), ha="center", va="top", fontsize=9.2, color="#212121", linespacing=1.45)
    return (x, y, w, h)

def ok(a, b, etiket="", stil="-", renk="#37474F", rad=0.0, dy=0, dx=0):
    ax.add_patch(FancyArrowPatch(a, b, arrowstyle="-|>", mutation_scale=16, lw=1.6, ls=stil, color=renk,
                                 connectionstyle=f"arc3,rad={rad}"))
    if etiket:
        ax.text((a[0] + b[0]) / 2 + dx, (a[1] + b[1]) / 2 + dy, etiket, ha="center", va="center",
                fontsize=8.2, color=renk, bbox=dict(fc="white", ec="none", pad=0.6, alpha=0.9))

ax.text(82, 87, "Omurga şeması — Şablon 2: Gerçek zamanlı satış ve stok takibi (G211210575, şube 2A)",
        ha="center", fontsize=15, fontweight="bold", color="#0D1B2A")

w, h, y1 = 21, 34, 46
xs = [2 + i * 27.4 for i in range(6)]
kutu(xs[0], y1, w, h, "Olay kaynağı", ["Python veri üreticisi", "araclar/uretici.py", "Python 3.12", "confluent-kafka 2.6.1", "kart: 200 olay/s, tepe 800"], R["giris"])
kutu(xs[1], y1, w, h, "Toplama", ["Üretici istemcisi", "acks=all · idempotent", "(kitte ayrı toplama", "katmanı yok)"], R["giris"])
kutu(xs[2], y1, w, h, "Günlük / Kuyruk", ["Apache Kafka 4.0.0", "KRaft · tek broker", "konu: satislar", "3 bölüm · RF=1", "anahtar: urun_id"], R["kuyruk"])
kutu(xs[3], y1, w, h, "Akış işleme", ["Apache Spark 3.5.3", "Structured Streaming", "watermark 35 dk", "checkpoint (S3)", "spark-sql-kafka 3.5.3"], R["isleme"])
kutu(xs[4], y1, w, h, "Servis deposu", ["MongoDB 7.0.48", "stok_durumu", "saatlik_ciro", "pymongo 4.10.1", "_id = magaza_urun"], R["depo"])
kutu(xs[5], y1, w, h, "Sunum", ["Python pano betiği", ("matplotlib " + mpl).strip(), "Mongo'dan okur", "çıktı: z9_pano.png"], R["sunum"])

y2, h2 = 6, 30
kutu(26, y2, 46, h2, "Ham / Parquet / Delta depolama", ["SeaweedFS 4.48 (S3 uyumlu, tek düğüm)", "ham/ : ham JSONL + boyut CSV", "islenmis/ : Parquet (ZSTD), akış çıktısı, checkpoint", "tablolar/ : Delta tabloları"], R["ham"])
kutu(86, y2, 50, h2, "Toplu işleme", ["Apache Spark 3.5.3 (batch) · hadoop-aws 3.3.4", "Delta Lake 3.2.1 · DuckDB 1.1.3 (S3 üzerinde Parquet)", "B1: en çok satan ürün / kategori", "B2: mağaza bazında iade oranı → CSV (kanit/)"], R["isleme"])

ym = y1 + h / 2
for i, et in enumerate(["olay", "JSON", "oku", "upsert", "sorgu"]):
    ok((xs[i] + w + 0.6, ym), (xs[i + 1] - 0.6, ym))
    ax.text(xs[i] + w + (xs[i+1]-xs[i]-w) / 2, ym + 2.6, et, fontsize=8, color="#37474F", ha="center")

ok((72.4, y2 + h2 / 2 + 3), (85.6, y2 + h2 / 2 + 3), "Parquet oku", dy=2.6)
ok((85.6, y2 + h2 / 2 - 5), (72.4, y2 + h2 / 2 - 5), "Delta yaz", dy=-2.6)
ok((xs[0] + 8, y1 - 0.5), (36, y2 + h2 + 0.5), "toplu üretim (--toplu)", dx=-12, dy=-1)
ok((xs[3] + 4, y1 - 0.5), (62, y2 + h2 + 0.5), "kesinleşmiş Parquet (append)", stil="--", dx=-4, dy=-2)

ax.text(82, 1.8, "Kitin tek bilgisayar sadeleştirmeleri: tek Kafka broker (RF=1), tek MongoDB, tek S3 düğümü, Spark local[*], güvenlik kapalı. "
        "Üretimde: Kafka RF=3 ve min.insync.replicas=2, Mongo replica set (w:majority), çoğaltmalı nesne deposu, Spark kümesi.",
        ha="center", fontsize=8.2, color="#455A64", wrap=True)
ax.text(82, -1.0, "Kullanılmadı: Elasticsearch 8.15.3 / Kibana 8.15.3 (kitte var, `--profile arama` kapalı).", ha="center", fontsize=8.2, color="#455A64")
fig.savefig("z0_omurga_sema.png", bbox_inches="tight", facecolor="white")
print("tamam")
