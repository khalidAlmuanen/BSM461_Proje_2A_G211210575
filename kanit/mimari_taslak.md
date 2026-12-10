# Z0 — NİHAİ MİMARİ ŞEMA VE GARANTİ TABLOSU (Adım 15)

**Ders:** BSM 461 — Büyük Veriye Giriş | **Şablon:** 2 — Gerçek Zamanlı Satış ve Stok Takibi | **Şube:** 2A | **Grup Kodu:** G211210575 | **Tarih:** 08.12.2026

## 1. Doldurulmuş Omurga Şeması (Nihai Hâl — `?` Yok)

```mermaid
flowchart LR
    U["Olay Kaynağı<br/>Python 3.12 · araclar/uretici.py<br/>--grup G211210575 --sablon satis"]
    K["Günlük / Kuyruk<br/>Apache Kafka 4.0.0 (KRaft)<br/>satislar (3p) / satislar-z8 (6p), RF=1"]
    H["Ham Depolama<br/>SeaweedFS 4.48 (S3 API)<br/>s3://ham/satis/ + boyut/*.csv"]
    AS["Akış İşleme<br/>Apache Spark 3.5.3<br/>Structured Streaming · is/akis_iskelet.py"]
    AB["Toplu İşleme<br/>Apache Spark 3.5.3 + DuckDB 1.1.3<br/>is/toplu_is.py · z5_*.py · z7_*.py"]
    DL["İşlenmiş & Tablo Katmanı<br/>Parquet (ZSTD) + Delta Lake 3.2.1<br/>s3://islenmis/ + s3://tablolar/"]
    M["Servis Deposu<br/>MongoDB 7.0.48<br/>bsm461_satis (IXSCAN, p99=7.55ms)"]
    P["Sunum / Pano<br/>Python 3.12 + Matplotlib 3.9.2<br/>analiz/servis_ve_pano.py · z10_grafikler.py"]

    U -->|"acks=all, idempotent"| K
    U -->|"14 gün JSONL + CSV"| H
    K -->|"6 bölüm, checkpoint"| AS
    H -->|"S3A + boyut join"| AB
    H -->|"başlangıç stoğu CSV"| AS
    AB -->|"ZSTD + ACID commit"| DL
    AS -->|"temiz olay arşivi + S3 ciro"| DL
    AS -->|"ReplaceOne upsert (_id=M_U)"| M
    M -->|"IXSCAN <= 200 ms"| P
    DL -->|"Z5/Z10 toplu analiz"| P
```

## 2. Bileşen ve Sürüm Tablosu

| Katman | Bileşen ve Doğrulanmış Sürüm | Görev | Yerel Kit Sadeleştirmesi | Üretim Karşılığı |
|---|---|---|---|---|
| Olay Kaynağı | Python 3.12, `confluent-kafka 2.6.1` | Satış/iade/stok olay üretimi | Tek üretici süreci | Çoklu POS/API üreticileri |
| Kuyruk / Günlük | Apache Kafka `4.0.0` (KRaft) | Anlık olay akışı (`satislar-z8`, 6 bölüm) | Tek broker, `RF=1`, TLS/SASL kapalı | ≥3 broker, `RF=3`, `min.insync.replicas=2`, TLS/SASL |
| Nesne Deposu | SeaweedFS `4.48` (S3 API) | `ham`, `islenmis`, `tablolar` kovaları | Tek düğüm, statik anahtar | Çok düğümlü S3/MinIO, erasure coding, IAM |
| Toplu İşleme | Apache Spark `3.5.3` (Java 17, Scala 2.12), DuckDB `1.1.3` | Temizleme, Join, AQE, Z2/Z4/Z5 | `local[*]` / `local[2]`, 1 GB driver | Dağıtık Spark kümesi (YARN/K8s) |
| Tablo Biçimi | Delta Lake `3.2.1` + Parquet (ZSTD) | Sürümleme, Time Travel, atomik commit | Tek yazıcı | Eşzamanlı yazıcı desteği, düzenli `OPTIMIZE`/`VACUUM` |
| Akış İşleme | Spark `3.5.3` Structured Streaming | Kritik stok, 1 saatlik net ciro, ham arşiv | Tek makine, yerel/S3 checkpoint | Çok executor'lı Streaming kümesi (≥6 çekirdek) |
| Servis Deposu | MongoDB `7.0.48` (`pymongo 4.10.1`) | `stok_durumu` (`M_U`), `saatlik_ciro` | Tek düğüm, kimlik doğrulama kapalı | 3 düğümlü Replica Set (`w:majority`), hashed shard |
| Sunum / Pano | Python `3.12`, Matplotlib `3.9.2`, Pandas `2.2.3` | Z9 stok/ciro panosu + Z10 Batch grafikleri | Statik PNG yenileme betiği | Canlı web panosu (Grafana/Kibana/React) |

## 3. Her Ok İçin Nihai Garanti Tablosu (Z0)

| Ok | ① Kaç Kopya? (Kit → Üretim) | ② Sıra Garantisi Var mı? | ③ Ağ Bölünürse / Arıza Olursa Ne Olur? |
|---|---|---|---|
| Kaynak → Kafka | Kit: `RF=1` (tek broker) · Üretim: `RF=3`, `min.insync.replicas=2` | Yalnızca aynı `urun_id` bölümü içinde sıralı; bölümler arası küresel sıra yok | **Deneyle kanıtlandı (Z11):** Broker durunca 10/10 mesaj 5 s'de `_MSG_TIMED_OUT` verir (CP/durur). Üretimde lider devri ile devam eder |
| Kaynak → S3 (`ham`) | Kit: 1 kopya (tek SeaweedFS) · Üretim: ≥3 kopya / erasure coding | Dosyalar/olaylar arası genel sıra yok (`tarih=` klasörlü) | S3 erişilemezse toplu yazma başarısız olur; aynı `--grup` koduyla yeniden üretilebilir |
| Kafka → Spark Streaming | Kit: `RF=1`, offset checkpoint S3/yerel · Üretim: `RF=3` + dağıtık checkpoint | Bölüm içi offset sırası korunur; olay zamanı geç veri nedeniyle karışık gelir | Broker kesilirse okuma durur; yeniden başlayınca checkpoint offset'inden devam eder (Z8: 0 kayıp, 0 çift sayım) |
| S3 (`ham`) → Spark Batch | Kit: 1 kopya · Üretim: çoklu kopya | Açık `orderBy` olmadan satır sırası garanti edilmez | Okuma hatasında iş başarısız olur; kaynak ham veri değişmeden korunur |
| Spark Batch → Parquet / Delta | Kit: 1 kopya · Delta `_delta_log` atomik commit | Delta sürüm sırası (`v0 → v1`) atomik ve sıralıdır | **Deneyle kanıtlandı (Z7):** Kesintide düz Parquet okunamaz (`0` dosya), Delta `v0`'ı tam korur |
| Spark Streaming → S3 (`islenmis`) | Kit: 1 kopya + FileStreamSink commit log · Üretim: Delta/S3 çoklu kopya | Pencere kapanış sırasına göre `append` | Yeniden başlatmada checkpoint + commit log ile çift yazım önlenir (Z8: 201/201) |
| Spark Streaming → MongoDB | Kit: 1 kopya · Üretim: 3 düğümlü Replica Set (`w:majority`) | `ReplaceOne({_id}, upsert=True)` idempotent; en son işlenen mikro-yığın yansır | MongoDB kesilirse `foreachBatch` hata verir, checkpoint ilerlemez; erişim dönünce güvenle yeniden denenir |
| MongoDB → Pano | Kit: 1 kopya, `IXSCAN` indeksli okuma | Okuma anındaki son yazılmış durumu gösterir (eventual/near-real-time, ≤30–60 s) | Veritabanı erişilemezse pano güncellenemez; son üretilen görsel kalır |
