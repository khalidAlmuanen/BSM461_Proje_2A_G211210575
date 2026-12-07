# -*- coding: utf-8 -*-
"""Z8/Z6 dogrulama yardimcisi:
1) Ayni urun_id icin iki farkli magaza (magaza_id=1 ve magaza_id=2) + birebir tekrar
   + farkli zamanda ayni siparis_id (uretici yeniden baslatma simulasyonu) gonderir.
2) S3 restart deneyi icin kontrollu olay partisi ve watermark ilerletici olay gonderir.
"""
import argparse
import json
import sys
from datetime import datetime, timedelta, timezone
from confluent_kafka import Producer

sys.path.insert(0, "/kit/araclar")
from ortak import KAFKA


def ts(dt):
    return dt.astimezone(timezone.utc).isoformat(timespec="milliseconds").replace("+00:00", "Z")


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--mod", required=True, choices=["mongo_key_test", "restart_parti1", "restart_parti2"])
    ap.add_argument("--konu", required=True)
    a = ap.parse_args()

    p = Producer({"bootstrap.servers": KAFKA, "acks": "all", "enable.idempotence": True})
    simdi = datetime.now(timezone.utc).replace(second=10, microsecond=0)

    if a.mod == "mongo_key_test":
        # Ayni urun_id=1 icin iki farkli magaza (M1 ve M2)
        # + M1 icin birebir tekrar (ayiklanmali)
        # + M2 icin ayni siparis_id='S000000001' fakat farkli zaman ve magaza (silinmemeli!)
        olaylar = [
            {"olay_zamani": ts(simdi - timedelta(seconds=30)), "siparis_id": "S000000001", "magaza_id": 1, "urun_id": 1, "adet": 5, "birim_fiyat": 100.0, "tur": "satis"},
            {"olay_zamani": ts(simdi - timedelta(seconds=30)), "siparis_id": "S000000001", "magaza_id": 1, "urun_id": 1, "adet": 5, "birim_fiyat": 100.0, "tur": "satis"},  # gercek tekrar
            {"olay_zamani": ts(simdi - timedelta(seconds=20)), "siparis_id": "S000000001", "magaza_id": 2, "urun_id": 1, "adet": 7, "birim_fiyat": 100.0, "tur": "satis"},  # farkli magaza, ayni urun_id ve ayni siparis_id
            {"olay_zamani": ts(simdi - timedelta(seconds=10)), "siparis_id": "S000000001", "magaza_id": 1, "urun_id": 1, "adet": 3, "birim_fiyat": 100.0, "tur": "satis"},  # uretici restart: ayni siparis_id, farkli olay_zamani
            {"olay_zamani": ts(simdi - timedelta(seconds=5)),  "siparis_id": "S000000002", "magaza_id": 2, "urun_id": 1, "adet": 2, "birim_fiyat": 100.0, "tur": "iade"},
            {"olay_zamani": ts(simdi),                         "siparis_id": "S000000003", "magaza_id": 1, "urun_id": 2, "adet": 500, "birim_fiyat": 50.0, "tur": "satis"}, # kritik stok tetikleyici
            {"olay_zamani": ts(simdi),                         "siparis_id": "S000000004", "magaza_id": 2, "urun_id": 2, "adet": 500, "birim_fiyat": 50.0, "tur": "satis"}, # kritik stok tetikleyici (ayni urun_id=2, farkli magaza)
        ]
        for o in olaylar:
            p.produce(a.konu, key=str(o["urun_id"]).encode(), value=json.dumps(o).encode("utf-8"))
        p.flush(10)
        print(f"mongo_key_test: {len(olaylar)} ham mesaj (1 birebir tekrar dahil -> 6 tekil olay) '{a.konu}' konusuna gonderildi.")

    elif a.mod == "restart_parti1":
        # Pencere 1: 100 tekil satis (+ 5 birebir tekrar = 105 ham mesaj)
        # + Pencere 1'i kapatacak watermark ilerletici 1 olay (3 dk sonra)
        baz = datetime(2026, 12, 8, 10, 0, 10, tzinfo=timezone.utc)
        gonderilen = 0
        for i in range(1, 101):
            o = {
                "olay_zamani": ts(baz + timedelta(milliseconds=i * 100)),
                "siparis_id": f"P1_{i:05d}",
                "magaza_id": (i % 5) + 1,
                "urun_id": (i % 10) + 1,
                "adet": 2,
                "birim_fiyat": 50.0,
                "tur": "satis",
            }
            payload = json.dumps(o).encode("utf-8")
            p.produce(a.konu, key=str(o["urun_id"]).encode(), value=payload)
            gonderilen += 1
            if i <= 5:
                p.produce(a.konu, key=str(o["urun_id"]).encode(), value=payload)
                gonderilen += 1
        # Watermark'i 10:03'e ilerlet ki 10:00-10:01 penceresi S3'e yazilsin
        wm_o = {
            "olay_zamani": ts(baz + timedelta(minutes=3)),
            "siparis_id": "P1_WM",
            "magaza_id": 1,
            "urun_id": 1,
            "adet": 1,
            "birim_fiyat": 10.0,
            "tur": "satis",
        }
        p.produce(a.konu, key=b"1", value=json.dumps(wm_o).encode("utf-8"))
        gonderilen += 1
        p.flush(10)
        print(f"restart_parti1: {gonderilen} ham mesaj (100 pencere1 + 5 tekrar + 1 wm) gonderildi.")

    elif a.mod == "restart_parti2":
        # Yeniden baslatma sonrasi Pencere 2: 100 tekil satis (+ 5 birebir tekrar)
        # + Watermark'i 10:08'e ilerlet ki 10:03 ve 10:05 pencereleri kapansin
        baz = datetime(2026, 12, 8, 10, 5, 10, tzinfo=timezone.utc)
        gonderilen = 0
        for i in range(1, 101):
            o = {
                "olay_zamani": ts(baz + timedelta(milliseconds=i * 100)),
                "siparis_id": f"P2_{i:05d}",
                "magaza_id": (i % 5) + 1,
                "urun_id": (i % 10) + 1,
                "adet": 2,
                "birim_fiyat": 50.0,
                "tur": "satis",
            }
            payload = json.dumps(o).encode("utf-8")
            p.produce(a.konu, key=str(o["urun_id"]).encode(), value=payload)
            gonderilen += 1
            if i <= 5:
                p.produce(a.konu, key=str(o["urun_id"]).encode(), value=payload)
                gonderilen += 1
        wm_o = {
            "olay_zamani": ts(baz + timedelta(minutes=3)),
            "siparis_id": "P2_WM",
            "magaza_id": 1,
            "urun_id": 1,
            "adet": 1,
            "birim_fiyat": 10.0,
            "tur": "satis",
        }
        p.produce(a.konu, key=b"1", value=json.dumps(wm_o).encode("utf-8"))
        gonderilen += 1
        p.flush(10)
        print(f"restart_parti2: {gonderilen} ham mesaj (100 pencere2 + 5 tekrar + 1 wm) gonderildi.")


if __name__ == "__main__":
    main()
