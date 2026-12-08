# -*- coding: utf-8 -*-
"""Z8 uyari gecikmesi olcumu (kart: uyari <= 120 sn).

Kafka'ya, stogu esigin altina dusuren TEK bir satis olayi yollar ve MongoDB `stok_durumu`
belgesi `kritik_mi = true` olana kadar gecen sureyi olcer. Spark `--cikti mongo` ile
calisiyor olmali (tetik 30 sn). Her deneme ayri (magaza, urun) cifti kullanir; ciftler
gercek verinin disinda (magaza 990, urun 9000+).

Calistirma (Spark mongo kipinde acikken):
  docker compose exec -T araclar python araclar/z8_uyari_gecikmesi.py --deneme 6 --aralik 17
"""
import argparse, json, sys, time, uuid
from datetime import datetime, timezone

sys.path.insert(0, "/kit/araclar")
from ortak import KAFKA

ap = argparse.ArgumentParser()
ap.add_argument("--deneme", type=int, default=6)
ap.add_argument("--aralik", type=float, default=17.0, help="denemeler arasi sn (30'un kati olmasin)")
ap.add_argument("--magaza", type=int, default=990)
ap.add_argument("--urun-baslangic", type=int, default=9000)
ap.add_argument("--zaman-asimi", type=float, default=300.0)
ap.add_argument("--temizle", type=int, default=1, help="1: bitince bu belgeleri sil")
a = ap.parse_args()

from confluent_kafka import Producer
import pymongo

p = Producer({"bootstrap.servers": KAFKA, "acks": "all", "enable.idempotence": True})
db = pymongo.MongoClient("mongodb://mongo:27017/", serverSelectionTimeoutMS=5000)["bsm461_satis"]["stok_durumu"]

def zd(an):
    return an.astimezone(timezone.utc).isoformat(timespec="milliseconds").replace("+00:00", "Z")

sonuc, idler = [], []
for i in range(a.deneme):
    urun = a.urun_baslangic + i
    _id = f"{a.magaza}_{urun}"
    idler.append(_id)
    olay = {"olay_zamani": zd(datetime.now(timezone.utc)),
            "siparis_id": "U" + uuid.uuid4().hex[:12],
            "magaza_id": a.magaza, "urun_id": urun, "adet": 95, "birim_fiyat": 10.0, "tur": "satis"}
    p.produce("satislar", key=str(urun), value=json.dumps(olay).encode("utf-8"))
    p.flush()
    t0 = time.time()
    gorulen = None
    while time.time() - t0 < a.zaman_asimi:
        d = db.find_one({"_id": _id})
        if d and d.get("kritik_mi") is True:
            gorulen = time.time() - t0
            break
        time.sleep(0.25)
    sonuc.append(gorulen)
    print(f"[uyari] deneme={i+1} urun={urun} gecikme_sn={'%.1f' % gorulen if gorulen is not None else 'ZAMAN ASIMI'}", flush=True)
    kalan = a.aralik - ((time.time() - t0) % a.aralik) if gorulen is not None else 0
    if i < a.deneme - 1:
        time.sleep(max(kalan, 1))

gecerli = [x for x in sonuc if x is not None]
print("\n[uyari] ===== OZET =====")
if gecerli:
    print(f"[uyari] basarili: {len(gecerli)}/{len(sonuc)}  min={min(gecerli):.1f} sn  ort={sum(gecerli)/len(gecerli):.1f} sn  maks={max(gecerli):.1f} sn")
    print(f"[uyari] kart siniri 120 sn: {'KARSILANDI' if max(gecerli) <= 120 and len(gecerli)==len(sonuc) else 'KARSILANMADI'}")
else:
    print("[uyari] hic olay gorulmedi (Spark mongo kipinde calisiyor mu?)")
if a.temizle:
    db.delete_many({"_id": {"$in": idler}})
    print("[uyari] test belgeleri silindi")
