# -*- coding: utf-8 -*-
"""Z3: Kafka uretici acks bedeli (acks=1 ile acks=all), kitin tek broker ortaminda.
Iki kosuda da idempotence KAPALI (tek degisken acks). Ikinci bolum mesaj basina gercek onay suresini
(produce + flush) olcer; ilk bolum toplu gonderimde hizi olcer.
Calistirma (proje klasorunde):
  docker compose exec -T araclar python /kit/araclar/z3_acks_olcum.py
Gecici konu 'acks_test' olusturulur ve sonunda silinir; 'satislar' konusuna dokunmaz.
Spark ve uretici calismiyorken calistirin."""
import argparse, os, statistics, sys, time
sys.path.insert(0, "/kit/araclar")
from ortak import KAFKA
from confluent_kafka import Producer
from confluent_kafka.admin import AdminClient, NewTopic

ap = argparse.ArgumentParser()
ap.add_argument("--broker", default=KAFKA)
ap.add_argument("--mesaj", type=int, default=20000)
ap.add_argument("--tekrar", type=int, default=3)
ap.add_argument("--boyut", type=int, default=200, help="mesaj bayt")
a = ap.parse_args()

KONU = "acks_test"
adm = AdminClient({"bootstrap.servers": a.broker})
for f in adm.create_topics([NewTopic(KONU, num_partitions=3, replication_factor=1)]).values():
    try:
        f.result()
    except Exception as e:
        print("[acks] konu:", e)
time.sleep(2)

yuk = ("x" * a.boyut).encode()


def kos(acks):
    gecikme = []
    hata = [0]

    p = Producer({"bootstrap.servers": a.broker, "acks": acks,
                  "enable.idempotence": False, "linger.ms": 0})
    t0 = time.perf_counter()
    for i in range(a.mesaj):
        # mesaj basina gonderim zamani: delivery callback'te kullanilir
        t = time.perf_counter()
        def mk(t=t):
            def c(err, msg):
                if err:
                    hata[0] += 1
                else:
                    gecikme.append(time.perf_counter() - t)
            return c
        p.produce(KONU, key=str(i % 500), value=yuk, on_delivery=mk())
        p.poll(0)
    p.flush(60)
    sure = time.perf_counter() - t0
    g = sorted(gecikme)
    return {"sure": sure, "hiz": a.mesaj / sure, "ort_ms": statistics.mean(g) * 1000,
            "p99_ms": g[int(len(g) * 0.99) - 1] * 1000, "hata": hata[0]}


def tek_tek(acks, n=500):
    p = Producer({"bootstrap.servers": a.broker, "acks": acks, "enable.idempotence": False, "linger.ms": 0})
    L = []
    for i in range(n):
        t = time.perf_counter()
        p.produce(KONU, key=str(i % 500), value=yuk)
        p.flush(10)
        L.append((time.perf_counter() - t) * 1000)
    L.sort()
    return statistics.mean(L), L[int(n * 0.99) - 1]


kos("all")  # isinma, olcume katilmaz
print("[acks] isinma turu bitti (olcume katilmadi)")
sonuc = {"1": [], "all": []}
for r in range(a.tekrar):
    for acks in (["1", "all"] if r % 2 == 0 else ["all", "1"]):
        s = kos(acks)
        sonuc[acks].append(s)
        print(f"[acks] tur {r+1} acks={acks}: {s['hiz']:.0f} mesaj/s, ort {s['ort_ms']:.1f} ms, "
              f"p99 {s['p99_ms']:.1f} ms, hata {s['hata']}")

print("\n[acks] OZET (tur ortalamasi)")
for acks in ("1", "all"):
    L = sonuc[acks]
    print(f"[acks] acks={acks}: hiz {statistics.mean(x['hiz'] for x in L):.0f} mesaj/s, "
          f"ort {statistics.mean(x['ort_ms'] for x in L):.1f} ms, "
          f"p99 {statistics.mean(x['p99_ms'] for x in L):.1f} ms, mesaj {a.mesaj}, tekrar {a.tekrar}")

print("\n[acks] TEK TEK (her mesaj icin produce + flush, 500 mesaj, 3 tekrar)")
for acks in ("1", "all"):
    R = [tek_tek(acks) for _ in range(3)]
    print(f"[acks] acks={acks}: onay ort {statistics.mean(r[0] for r in R):.2f} ms, "
          f"p99 {statistics.mean(r[1] for r in R):.2f} ms")
adm.delete_topics([KONU])
print("[acks] gecici konu silindi")
