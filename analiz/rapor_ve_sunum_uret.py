# -*- coding: utf-8 -*-
"""BSM 461 Final Raporu ve Sunum HTML/PDF ureticisi (G211210575, 2A)."""
import argparse
import base64
import html
from pathlib import Path

ap = argparse.ArgumentParser(description="BSM 461 Final Raporu ve Sunum HTML ureticisi.")
ap.add_argument(
    "--teslim-commit",
    default=None,
    help="SABIS raporu kapagina ve son sayfasina yazilacak tam git rev-parse teslim commit kimligi",
)
ap.add_argument(
    "--imza-dizin",
    default=None,
    help="Ozel SABIS raporu icin 3 gercek el yazisi imza PNG klasoru (khalid_signature.png, fatmagul_signature.png, polad_signature.png)",
)
ap.add_argument("--cikti-dizin", default=None, help="HTML cikti dizini (varsayilan: teslim/)")
_args, _ = ap.parse_known_args()

KOK = Path(__file__).resolve().parent.parent
KANIT = KOK / "kanit"
CIKTI_DIR = Path(_args.cikti_dizin) if _args.cikti_dizin else (KOK / "teslim")
CIKTI_DIR.mkdir(parents=True, exist_ok=True)
if _args.teslim_commit:
    TESLIM_COMMIT_HTML = f"<code>{html.escape(_args.teslim_commit.strip())}</code>"
else:
    TESLIM_COMMIT_HTML = (
        "Git etiketi: <code>teslim</code> "
        "(tam commit kimliği, etiket yayımlandıktan sonra üretilen nihai SABİS PDF'inde yer alır)"
    )


def b64_file(p: Path) -> str:
    ext = p.suffix.lower().lstrip(".")
    mime = "jpeg" if ext in ("jpg", "jpeg") else "png"
    data = base64.b64encode(p.read_bytes()).decode("ascii")
    return f"data:image/{mime};base64,{data}"


SIG_DATA = None
if _args.imza_dizin:
    imza_dir = Path(_args.imza_dizin)
    gerekli = {
        "khalid": imza_dir / "khalid_signature.png",
        "fatmagul": imza_dir / "fatmagul_signature.png",
        "polad": imza_dir / "polad_signature.png",
    }
    eksik = [str(p) for p in gerekli.values() if not p.is_file()]
    if eksik:
        raise FileNotFoundError("Eksik gercek imza dosyasi: " + ", ".join(eksik))
    SIG_DATA = {k: b64_file(v) for k, v in gerekli.items()}

if SIG_DATA:
    FINAL_APPROVAL_TABLE_HTML = f"""
  <table>
    <colgroup><col style="width:16%"><col style="width:17%"><col style="width:31%"><col style="width:13%"><col style="width:23%"></colgroup>
    <thead><tr><th>Ad Soyad</th><th>Öğrenci No</th><th>Sorumluluk</th><th>Onay</th><th>İmza</th></tr></thead>
    <tbody>
    <tr><td><strong>Khalid Almuanen</strong></td><td style="white-space:nowrap;"><code>G211210575</code></td><td>Z1, Z2, Z4, Z5, Z7 (depolama, Parquet, Batch, Delta; Z0/Z11/Z12 ortak)</td><td><strong>Onaylandı</strong></td><td style="text-align:center;vertical-align:middle;padding:3px;"><img src="{SIG_DATA['khalid']}" alt="Khalid Almuanen İmzası" style="max-height:17mm;max-width:100%;object-fit:contain;display:block;margin:0 auto;"></td></tr>
    <tr><td><strong>Fatmagül Kurt</strong></td><td style="white-space:nowrap;"><code>G231210048</code></td><td>Z3, Z6, Z8, Z9 (bölümleme, MongoDB, Streaming, pano; Z0/Z11/Z12 ortak)</td><td><strong>Onaylandı</strong></td><td style="text-align:center;vertical-align:middle;padding:3px;"><img src="{SIG_DATA['fatmagul']}" alt="Fatmagül Kurt İmzası" style="max-height:17mm;max-width:100%;object-fit:contain;display:block;margin:0 auto;"></td></tr>
    <tr><td><strong>Polad Hatamov</strong></td><td style="white-space:nowrap;"><code>B231210559</code></td><td>Z10, KVKK, raporun bütünleştirilmesi (Z0/Z11/Z12 ortak)</td><td><strong>Onaylandı</strong></td><td style="text-align:center;vertical-align:middle;padding:3px;"><img src="{SIG_DATA['polad']}" alt="Polad Hatamov İmzası" style="max-height:17mm;max-width:100%;object-fit:contain;display:block;margin:0 auto;"></td></tr>
    </tbody>
  </table>
  <p style="margin-top:12px;"><strong>Grup Beyanı:</strong> Yukarıda adları ve gerçek ıslak imza görüntüleri yer alan üç grup üyesi, raporun ve sunumun içeriğini, kullanılan ölçüm ve kanıtların doğruluğunu ve yukarıdaki görev dağılımını inceleyip onayladığını beyan eder.</p>
"""
else:
    FINAL_APPROVAL_TABLE_HTML = """
  <table>
    <colgroup><col style="width:20%"><col style="width:15%"><col style="width:49%"><col style="width:16%"></colgroup>
    <thead><tr><th>Ad Soyad</th><th>Öğrenci No</th><th>Sorumluluk</th><th>Onay</th></tr></thead>
    <tbody>
    <tr><td><strong>Khalid Almuanen</strong></td><td><code>G211210575</code></td><td>Z1, Z2, Z4, Z5, Z7 (depolama, Parquet, Batch, Delta; Z0/Z11/Z12 ortak)</td><td><strong>Onaylandı</strong></td></tr>
    <tr><td><strong>Fatmagül Kurt</strong></td><td><code>G231210048</code></td><td>Z3, Z6, Z8, Z9 (bölümleme, MongoDB, Streaming, pano; Z0/Z11/Z12 ortak)</td><td><strong>Onaylandı</strong></td></tr>
    <tr><td><strong>Polad Hatamov</strong></td><td><code>B231210559</code></td><td>Z10, KVKK, raporun bütünleştirilmesi (Z0/Z11/Z12 ortak)</td><td><strong>Onaylandı</strong></td></tr>
    </tbody>
  </table>
  <p style="margin-top:12px;"><strong>Grup Beyanı (Açık Depo Kopyası):</strong> Yukarıda adları yer alan üç grup üyesi, raporun ve sunumun içeriğini, kullanılan ölçüm ve kanıtların doğruluğunu ve yukarıdaki görev dağılımını inceleyip onayladığını beyan eder. Kişisel gizlilik gereği öğrencilerin gerçek el yazısı imza görüntüleri açık GitHub deposunda yayımlanmaz; yalnızca SABİS'e yüklenen nihai teslim PDF'inde yer alır.</p>
"""


def b64_img(rel_path: str) -> str:
    p = KANIT / rel_path
    data = base64.b64encode(p.read_bytes()).decode("ascii")
    return f"data:image/png;base64,{data}"


def read_text(rel_path: str) -> str:
    return (KANIT / rel_path).read_text(encoding="utf-8", errors="replace")


ARCH_SVG = """
<svg viewBox="0 0 980 375" xmlns="http://www.w3.org/2000/svg" style="width:100%;height:auto;font-family:'Segoe UI',Arial,sans-serif;">
  <defs>
    <marker id="arr" viewBox="0 0 10 10" refX="9" refY="5" markerWidth="6" markerHeight="6" orient="auto-start-reverse">
      <path d="M 0 1 L 10 5 L 0 9 z" fill="#2c3e50"/>
    </marker>
  </defs>
  <rect x="0" y="0" width="980" height="375" rx="10" fill="#f8fafc" stroke="#cbd5e1"/>
  <!-- Top Stream Path -->
  <rect x="12" y="28" width="144" height="84" rx="8" fill="#1e3a8a" stroke="#1e40af"/>
  <text x="84" y="53" fill="#fff" font-size="13" font-weight="bold" text-anchor="middle">Olay Kaynağı</text>
  <text x="84" y="73" fill="#dbeafe" font-size="11" text-anchor="middle">Python 3.12 · uretici.py</text>
  <text x="84" y="92" fill="#bfdbfe" font-size="10.5" text-anchor="middle">G211210575 · satis</text>

  <rect x="206" y="28" width="156" height="84" rx="8" fill="#0f766e" stroke="#115e59"/>
  <text x="284" y="53" fill="#fff" font-size="13" font-weight="bold" text-anchor="middle">Günlük / Kuyruk</text>
  <text x="284" y="73" fill="#ccfbf1" font-size="11" text-anchor="middle">Apache Kafka 4.0.0</text>
  <text x="284" y="92" fill="#99f6e4" font-size="10.5" text-anchor="middle">satislar-z8 (6p), RF=1</text>

  <rect x="412" y="28" width="166" height="84" rx="8" fill="#b45309" stroke="#92400e"/>
  <text x="495" y="53" fill="#fff" font-size="13" font-weight="bold" text-anchor="middle">Akış İşleme (Z8)</text>
  <text x="495" y="73" fill="#fef3c7" font-size="11" text-anchor="middle">Spark 3.5.3 Streaming</text>
  <text x="495" y="92" fill="#fde68a" font-size="10.5" text-anchor="middle">akis_iskelet.py · WM</text>

  <rect x="626" y="28" width="154" height="84" rx="8" fill="#15803d" stroke="#166534"/>
  <text x="703" y="53" fill="#fff" font-size="13" font-weight="bold" text-anchor="middle">Servis Deposu (Z6)</text>
  <text x="703" y="73" fill="#dcfce7" font-size="11" text-anchor="middle">MongoDB 7.0.48</text>
  <text x="703" y="92" fill="#bbf7d0" font-size="10.5" text-anchor="middle">IXSCAN · p99=7,55 ms</text>

  <rect x="828" y="28" width="140" height="84" rx="8" fill="#6d28d9" stroke="#5b21b6"/>
  <text x="898" y="53" fill="#fff" font-size="13" font-weight="bold" text-anchor="middle">Sunum / Pano (Z9)</text>
  <text x="898" y="73" fill="#ede9fe" font-size="11" text-anchor="middle">Python + Matplotlib</text>
  <text x="898" y="92" fill="#ddd6fe" font-size="10.5" text-anchor="middle">Stok, Ciro, Z10</text>

  <!-- Bottom Batch Path -->
  <rect x="202" y="236" width="176" height="84" rx="8" fill="#334155" stroke="#1e293b"/>
  <text x="290" y="261" fill="#fff" font-size="13" font-weight="bold" text-anchor="middle">Ham Depolama (Z4)</text>
  <text x="290" y="281" fill="#e2e8f0" font-size="11" text-anchor="middle">SeaweedFS 4.48 (S3 API)</text>
  <text x="290" y="300" fill="#cbd5e1" font-size="10.5" text-anchor="middle">s3://ham/satis/ (3M JSONL)</text>

  <rect x="414" y="236" width="178" height="84" rx="8" fill="#c2410c" stroke="#9a3412"/>
  <text x="503" y="261" fill="#fff" font-size="13" font-weight="bold" text-anchor="middle">Toplu İşleme (Z5)</text>
  <text x="503" y="281" fill="#ffedd5" font-size="11" text-anchor="middle">Spark 3.5.3 + DuckDB 1.1</text>
  <text x="503" y="300" fill="#fed7aa" font-size="10.5" text-anchor="middle">AQE + BroadcastHashJoin</text>

  <rect x="626" y="236" width="176" height="84" rx="8" fill="#0369a1" stroke="#075985"/>
  <text x="714" y="261" fill="#fff" font-size="13" font-weight="bold" text-anchor="middle">Tablo Katmanı (Z2/Z7)</text>
  <text x="714" y="281" fill="#e0f2fe" font-size="11" text-anchor="middle">Parquet ZSTD + Delta 3.2</text>
  <text x="714" y="300" fill="#bae6fd" font-size="10.5" text-anchor="middle">ACID · Time Travel · v0/v1</text>

  <!-- Arrows -->
  <line x1="156" y1="70" x2="204" y2="70" stroke="#2c3e50" stroke-width="2" marker-end="url(#arr)"/>
  <text x="180" y="59" fill="#1e293b" font-size="10" font-weight="600" text-anchor="middle">acks=all</text>

  <line x1="362" y1="70" x2="410" y2="70" stroke="#2c3e50" stroke-width="2" marker-end="url(#arr)"/>
  <text x="386" y="59" fill="#1e293b" font-size="10" font-weight="600" text-anchor="middle">6 bölüm</text>

  <line x1="578" y1="70" x2="624" y2="70" stroke="#2c3e50" stroke-width="2" marker-end="url(#arr)"/>
  <text x="601" y="59" fill="#1e293b" font-size="10" font-weight="600" text-anchor="middle">upsert</text>

  <line x1="780" y1="70" x2="826" y2="70" stroke="#2c3e50" stroke-width="2" marker-end="url(#arr)"/>
  <text x="803" y="59" fill="#1e293b" font-size="10" font-weight="600" text-anchor="middle">≤200ms</text>

  <!-- Source to Raw S3 -->
  <path d="M 84 112 L 84 278 L 200 278" fill="none" stroke="#2c3e50" stroke-width="2" marker-end="url(#arr)"/>
  <text x="142" y="268" fill="#1e293b" font-size="10" font-weight="600" text-anchor="middle">14 gün + boyut</text>

  <!-- Raw S3 to Batch -->
  <line x1="378" y1="278" x2="412" y2="278" stroke="#2c3e50" stroke-width="2" marker-end="url(#arr)"/>

  <!-- Raw S3 (baslangic_stok) to Streaming -->
  <path d="M 332 236 L 332 172 L 462 172 L 462 114" fill="none" stroke="#475569" stroke-width="1.8" stroke-dasharray="5,3" marker-end="url(#arr)"/>
  <text x="397" y="164" fill="#334155" font-size="10" font-weight="600" text-anchor="middle">baslangic_stok.csv</text>

  <!-- Batch to Delta/Parquet -->
  <line x1="592" y1="278" x2="624" y2="278" stroke="#2c3e50" stroke-width="2" marker-end="url(#arr)"/>

  <!-- Streaming to Cleaned Archive / S3 -->
  <path d="M 526 112 L 526 176 L 692 176 L 692 234" fill="none" stroke="#0369a1" stroke-width="2" stroke-dasharray="5,3" marker-end="url(#arr)"/>
  <text x="615" y="168" fill="#0369a1" font-size="10" font-weight="600" text-anchor="middle">temiz arşiv + S3 ciro</text>

  <!-- Delta to Dashboard/Z10 -->
  <path d="M 802 278 L 898 278 L 898 114" fill="none" stroke="#2c3e50" stroke-width="2" marker-end="url(#arr)"/>
  <text x="850" y="268" fill="#1e293b" font-size="10" font-weight="600" text-anchor="middle">Z5/Z10</text>

  <text x="490" y="354" fill="#475569" font-size="11" text-anchor="middle">Not: Yerel kitte tek Kafka broker (RF=1), tek SeaweedFS, tek MongoDB ve Spark local[*] kullanılmıştır; üretim karşılıkları Tablo 1'dedir.</text>
</svg>
"""

ARCH_SVG_SLIDE = ARCH_SVG.replace(
    "üretim karşılıkları Tablo 1'dedir.",
    "üretimde ≥3 düğüm, RF=3 ve dağıtık küme gerekir.",
)

senaryo_txt = html.escape(read_text("senaryo.txt").lstrip("\ufeff").strip())
explain_lines = read_text("explain-1.txt").splitlines()
explain_excerpt = html.escape("\n".join(explain_lines[:65]))

img_ortam = b64_img("ortam.png")
img_spark_stages = b64_img("spark-ui-stages.png")
img_spark_tasks = b64_img("spark-ui-task-dist.png")
img_z9_pano = b64_img("z9_pano.png")
img_z10_b1 = b64_img("z10_batch1_urun_kategori.png")
img_z10_b2 = b64_img("z10_batch2_iade_oranlari.png")

REPORT_HTML = f"""<!DOCTYPE html>
<html lang="tr">
<head>
<meta charset="utf-8">
<title>BSM 461 Dönem Projesi Raporu — G211210575 (2A)</title>
<style>
  @page {{ size: A4; margin: 14mm 14mm 14mm 14mm; }}
  body {{ font-family: 'Segoe UI', Arial, sans-serif; font-size: 11.5pt; line-height: 1.42; color: #1e293b; max-width: 182mm; }}
  h1 {{ font-size: 16pt; color: #0f172a; border-bottom: 2px solid #1e3a8a; padding-bottom: 4px; margin-top: 16px; page-break-after: avoid; break-after: avoid; page-break-inside: avoid; break-inside: avoid; }}
  h2 {{ font-size: 13pt; color: #1e3a8a; margin-top: 12px; margin-bottom: 5px; page-break-after: avoid; break-after: avoid; page-break-inside: avoid; break-inside: avoid; }}
  h3 {{ font-size: 11.8pt; color: #334155; margin-top: 8px; margin-bottom: 4px; page-break-after: avoid; break-after: avoid; page-break-inside: avoid; break-inside: avoid; }}
  p {{ margin: 6px 0; text-align: justify; }}
  ul, ol {{ margin: 5px 0 8px 20px; }}
  li {{ margin-bottom: 3px; }}
  table {{ width: 100%; table-layout: fixed; border-collapse: collapse; margin: 8px 0 10px 0; font-size: 11.2pt; page-break-inside: auto; break-inside: auto; }}
  thead {{ display: table-header-group; }}
  tr {{ page-break-inside: avoid; break-inside: avoid; }}
  .keep-block {{ page-break-inside: avoid; break-inside: avoid; }}
  th, td {{ border: 1px solid #cbd5e1; padding: 3px 4px; text-align: left; vertical-align: top; overflow-wrap: anywhere; }}
  th {{ background: #eff6ff; color: #0f172a; font-weight: 600; }}
  .num {{ text-align: right; }}
  .cover {{ page-break-after: always; }}
  .cover-box {{ border: 2px solid #1e3a8a; border-radius: 8px; padding: 14px 16px; background: #f8fafc; margin-top: 10px; }}
  .cover-title {{ font-size: 18pt; font-weight: 700; color: #1e3a8a; text-align: center; margin-bottom: 4px; }}
  .cover-sub {{ font-size: 12pt; color: #334155; text-align: center; margin-bottom: 12px; }}
  pre {{ background: #f1f5f9; border: 1px solid #cbd5e1; border-radius: 5px; padding: 7px 9px; font-size: 11.2pt; white-space: pre-wrap; overflow-wrap: anywhere; line-height: 1.25; }}
  code {{ background: #f1f5f9; padding: 1px 2px; border-radius: 3px; font-size: 11.2pt; overflow-wrap: anywhere; }}
  .fig {{ text-align: center; margin: 10px 0; page-break-inside: avoid; }}
  .fig img {{ max-width: 100%; max-height: 88mm; border: 1px solid #cbd5e1; border-radius: 4px; }}
  .cap {{ font-size: 11.2pt; color: #475569; margin-top: 4px; font-style: italic; }}
  .tbl-cap {{ font-size: 11.2pt; font-weight: 600; color: #0f172a; margin: 8px 0 3px 0; text-align: left; page-break-after: avoid; break-after: avoid; }}
  .note {{ background: #fffbeb; border-left: 4px solid #d97706; padding: 7px 10px; margin: 8px 0; font-size: 11.2pt; }}
  .pb {{ page-break-before: always; }}
</style>
</head>
<body>

<!-- 1. KAPAK -->
<div class="cover">
  <p style="text-align:center;font-weight:600;color:#475569;margin-bottom:2px;">SAKARYA ÜNİVERSİTESİ · BİLGİSAYAR MÜHENDİSLİĞİ BÖLÜMÜ</p>
  <p style="text-align:center;color:#64748b;margin-top:0;">BSM 461 — Büyük Veriye Giriş · 2026–2027 Güz Dönemi · Dr. Öğr. Üyesi Sümeyye Kaynak</p>
  <div class="cover-box">
    <div class="cover-title">Gerçek Zamanlı Satış ve Stok Takibi</div>
    <div class="cover-sub">Uçtan Uca Büyük Veri Hattı — Dönem Projesi Raporu (Şablon 2: <code>satis</code>)</div>
    <table>
      <tr><th style="width:28%;">Grup Kodu</th><td><strong>G211210575</strong> (en küçük öğrenci numarası)</td></tr>
      <tr><th>Şube</th><td>2. Öğretim A (<strong>2A</strong>)</td></tr>
      <tr><th>Şablon</th><td>Şablon 2 — Gerçek Zamanlı Satış ve Stok Takibi (<code>--sablon satis</code>)</td></tr>
      <tr><th>Grup Üyeleri</th><td>
        Üye 1: <code>G211210575</code> — <strong>Khalid Almuanen</strong> (Z1 ilk hesaplar, Z2, Z4, Z5, Z7)<br>
        Üye 2: <code>G231210048</code> — <strong>Fatmagül Kurt</strong> (Z3, Z6, Z8, Z9)<br>
        Üye 3: <code>B231210559</code> — <strong>Polad Hatamov</strong> (Z10, KVKK ve raporun bütünleştirilmesi)
      </td></tr>
      <tr><th>GitHub Deposu (Açık)</th><td><code>https://github.com/khalidAlmuanen/BSM461_Proje_2A_G211210575</code></td></tr>
      <tr><th>Teslim Commit Kimliği</th><td>{TESLIM_COMMIT_HTML}</td></tr>
      <tr><th>Teslim Tarihi</th><td>11 Aralık 2026</td></tr>
    </table>
    <h3 style="margin-top:10px;">Senaryo Kartı (<code>kanit/senaryo.txt</code>)</h3>
    <pre>{senaryo_txt}</pre>
  </div>
</div>

<!-- 2. ÖZET -->
<h1>2. Özet</h1>
<p>Bu projede bir mağaza zincirinin satış, iade ve stok girişi olaylarını işleyen uçtan uca bir büyük veri hattı kurulmuş, ölçülmüş ve kırılma noktaları deneysel olarak sınanmıştır. Hat; <strong>Apache Kafka 4.0.0</strong>, <strong>SeaweedFS 4.48 (S3)</strong>, <strong>Apache Spark 3.5.3</strong>, <strong>Parquet (ZSTD)</strong>, <strong>Delta Lake 3.2.1</strong>, <strong>MongoDB 7.0.48</strong> ve <strong>Python/Matplotlib</strong> bileşenlerinden oluşur.</p>
<p><strong>Cevaplanan dört analiz sorusu:</strong></p>
<ul>
  <li><strong>Toplu 1 (B1):</strong> Son 14 günde en çok satılan ürünler ve kategoriler hangileridir?</li>
  <li><strong>Toplu 2 (B2):</strong> Mağazalara göre iade oranları nasıl değişmektedir?</li>
  <li><strong>Akış 1 (S1):</strong> Hangi mağazalarda hangi ürünlerin stokları kritik seviyenin (&lt; 20 adet) altına düşmüştür?</li>
  <li><strong>Akış 2 (S2):</strong> Mağaza bazında son bir saatlik net satış cirosu nasıl değişmektedir?</li>
</ul>
<p><strong>En önemli üç bulgu:</strong></p>
<ol>
  <li><strong>Depolama ve Toplu Performans:</strong> Aynı 2.994.056 temiz kayıtta JSONL (399,31 MiB; 3,10 s) yerine Parquet ZSTD (28,16 MiB; 0,31 s) kullanımı boyutu <strong>%92,95</strong> azaltmış, sorguyu <strong>9,9×</strong> hızlandırmıştır. Z4'te 98 küçük dosyanın 14 dosyaya birleştirilmesi okumayı <strong>1,82×</strong> hızlandırmış; Z5'te <code>AUTO + AQE (shuffle=20)</code> ortalama <strong>7,698 s</strong> ile <code>SortMerge20</code>'den (18,754 s) <strong>2,44×</strong> hızlı çalışmıştır.</li>
  <li><strong>İş Bulgusu ve Çarpıklık:</strong> 14 günlük 8.075.059 satış adedinin <strong>%33,8</strong>'i <em>kozmetik</em> kategorisinden, tek başına <strong>%17,3</strong>'ü Ürün 1'den gelmiştir (Zipf çarpıklığı). Mağaza iade oranları ise 20 mağazada ağırlıklı ortalama <strong>%4,450</strong> etrafında dar bir aralıkta (%4,325–%4,603) seyretmiştir.</li>
  <li><strong>Akış, Servis ve Kırılma:</strong> MongoDB'de bileşik <code>_id=magaza_id_urun_id</code> ve <code>IXSCAN</code> indeksleri ile 1.000 sorguda <strong>p99 = 7,55 ms</strong> (≤ 200 ms) sağlanmıştır. Kısa 2 dk watermark altında %15 geç veride <strong>%8,95</strong>, %30 geç veride <strong>%16,22</strong> olay atılırken, deney kapsamındaki temizlenmiş olay arşivi uzlaştırmasıyla <strong>1.498/1.498</strong> geçerli tekil olay analitik hesaba dâhil edilmiştir. Z11'de Kafka durdurulunca 10/10 gönderim denemesi zaman aşımına uğramış, 800 olay/s + %50 geç veri yükünde Spark mikro-yığınları 20,765 s'ye kadar geride kalmıştır.</li>
</ol>

<!-- 3. MİMARİ (Z0) -->
<h1>3. Mimari Şema ve Garanti Tablosu (Z0)</h1>
<p>Şekil 1, sistemimizin nihai omurga şemasını göstermektedir. Tüm bileşenlerin sürümleri çalışan Docker konteynerlerinden doğrulanmıştır; taslak aşamasındaki hiçbir <code>?</code> işareti kalmamıştır.</p>
<div class="fig">
  {ARCH_SVG}
  <div class="cap">Şekil 1. G211210575 Gerçek Zamanlı Satış ve Stok Takibi nihai mimari omurga şeması (Z0).</div>
</div>

<h2>3.1. Her Ok İçin Garanti Tablosu ve Kit Sadeleştirmeleri</h2>
<p class="tbl-cap">Tablo 1. Mimari katmanlar arası garanti tablosu ve yerel kit → üretim karşılıkları (Z0).</p>
<table>
  <tr><th style="width:17%;">Ok</th><th style="width:27%;">① Kaç Kopya? (Kit → Üretim)</th><th style="width:24%;">② Sıra Garantisi</th><th style="width:32%;">③ Ağ Bölünmesi / Arıza Etkisi</th></tr>
  <tr><td>Kaynak → Kafka</td><td>Kit: tek broker, <code>RF=1</code> · Üretim: ≥3 broker, <code>RF=3</code>, <code>min.insync.replicas=2</code></td><td>Yalnızca aynı <code>urun_id</code> bölümü içinde sıralı; bölümler arası küresel sıra yok</td><td><strong>Z11'de kanıtlandı:</strong> Broker durunca 10/10 mesaj 5 s'de <code>_MSG_TIMED_OUT</code> verir. Üretimde lider devri ile devam eder</td></tr>
  <tr><td>Kaynak → S3 (<code>ham</code>)</td><td>Kit: 1 kopya (SeaweedFS 4.48) · Üretim: ≥3 kopya / erasure coding</td><td>Dosyalar arası genel sıra yok (<code>tarih=</code> klasörlü)</td><td>Depo kesilirse üretim durur; aynı <code>--grup</code> kodu ile deterministik yeniden üretim yapılır</td></tr>
  <tr><td>Kafka → Spark Streaming</td><td>Kit: <code>RF=1</code> + S3/yerel checkpoint · Üretim: <code>RF=3</code> + dağıtık checkpoint</td><td>Bölüm içi offset sırası korunur; olay zamanı geç veri nedeniyle karışık gelebilir</td><td>Kesintide okuma durur; yeniden başlayınca checkpoint offset'inden devam eder (Z8: 201/201, 0 kayıp)</td></tr>
  <tr><td>S3 (<code>ham</code>) → Spark Batch</td><td>Kit: 1 kopya · Üretim: çoklu kopya</td><td>Açık <code>orderBy</code> olmadan satır sırası garanti edilmez</td><td>Okuma hatasında iş başarısız olur; kaynak ham veri değişmez</td></tr>
  <tr><td>Spark Batch → Parquet / Delta</td><td>Kit: 1 kopya · Delta <code>_delta_log</code> atomik commit</td><td>Delta sürümleri (<code>v0 → v1</code>) sıralı ve atomiktir</td><td><strong>Z7'de kanıtlandı:</strong> Kesintide düz Parquet okunamaz (0 dosya), Delta <code>v0</code>'ı bozulmadan korur</td></tr>
  <tr><td>Spark Streaming → S3</td><td>Kit: 1 kopya + FileStreamSink commit log · Üretim: çoklu kopya Delta</td><td>Pencere kapanış sırasına göre <code>append</code></td><td>Checkpoint + commit log ile yeniden başlatmada çift yazım önlenir</td></tr>
  <tr><td>Spark Streaming → MongoDB</td><td>Kit: 1 kopya (MongoDB 7.0.48) · Üretim: 3 düğümlü Replica Set (<code>w:majority</code>)</td><td><code>ReplaceOne(_id, upsert=True)</code> idempotenttir; son mikro-yığın yansır</td><td>MongoDB kesilirse <code>foreachBatch</code> hata verir, checkpoint ilerlemez; dönüşte güvenle yeniden yazılır</td></tr>
  <tr><td>MongoDB → Pano</td><td>Kit: 1 kopya, <code>IXSCAN</code> indeksli sorgu</td><td>Okuma anındaki en güncel yazılmış belgeyi gösterir (30 s tetikleme tasarım hedefiyle yakın gerçek zamanlı; uçtan uca uyarı gecikmesi ayrıca ölçülmemiştir)</td><td>Bağlantı kesilirse pano güncellenemez, önceki çıktı kalır</td></tr>
</table>
<div class="note"><strong>Kit Sadeleştirmeleri:</strong> Eğitim kiti tek bilgisayarda çalışmak üzere tek Kafka düğümü (<code>RF=1</code>), tek SeaweedFS düğümü, tek MongoDB örneği, Spark <code>local[*]</code> ve kapalı TLS/kimlik doğrulama ile sadeleştirilmiştir. Üretimde her katmanda en az 3 kopya, TLS/SASL ve dağıtık kaynak yöneticisi gerekir.</div>

<!-- 4. ÖLÇEK VE EŞİK KARARI (Z1) -->
<h1>4. Ölçek ve Eşik Kararı (Z1)</h1>
<p>Senaryo kartımıza (<code>G211210575</code>) göre ortalama olay hızı <strong>200 olay/s</strong>, tepe yük katsayısı <strong>4</strong> (<strong>800 olay/s</strong>) ve ham veri saklama süresi <strong>1.095 gün</strong>dür. 100 olaylık Kafka örneğinde (<code>kanit/adim3_ornek100.jsonl</code>) ortalama UTF-8 JSON satır uzunluğu <strong>153,02 bayt</strong> (min 150, maks 160 bayt) ölçülmüştür. Kapasite planlaması ortalamaya değil <strong>tepe yüke (800 olay/s)</strong> göre yapılmalıdır; aksi hâlde en yoğun saatlerde kuyruk gecikmesi (consumer lag) birikir ve 120 s uyarı hedefi aşılır.</p>
<ul>
  <li><strong>Günlük olay (ortalama):</strong> 200 olay/s × 86.400 s = <strong>17.280.000 olay/gün</strong> → 17.280.000 × 153,02 bayt = <strong>2,644 GB/gün</strong>.</li>
  <li><strong>1.095 günlük ham JSON:</strong> 18.921.600.000 olay × 153,02 bayt = <strong>2,895 TB</strong> (≈ 2,633 TiB).</li>
  <li><strong>1.095 günlük Parquet ZSTD tahmini:</strong> Z2'de ölçülen <strong>%92,95</strong> boyut azalmasıyla (2,895 TB × 0,0705) ≈ <strong>0,204 TB (204 GB)</strong>. <em>Kritik ayrım:</em> Senaryo kartındaki "ham veri 1095 gün saklanır" şartı ham JSON için 2,895 TB gerektirir; ham JSON + işlenmiş Parquet ZSTD birlikte tutulursa toplam ≈ <strong>3,099 TB</strong> (üretimde 3 kopyayla ≈ 9,3 TB) gerekir.</li>
  <li><strong>Giriş aktarım hızı:</strong> Ortalama <strong>0,0306 MB/s</strong>, tepe yükte <strong>0,1224 MB/s</strong> (ağ değil, disk kapasitesi ve tek makine CPU/bellek ilk sınırdır).</li>
</ul>

<p class="tbl-cap">Tablo 2. Mevcut (1×), 10× ve 100× ölçeklerde 1.095 günlük saklama hacmi ve H1 eşik kararı (Z1).</p>
<table>
  <tr><th>Senaryo</th><th class="num">Ort. Hız</th><th class="num">Tepe Hız</th><th class="num">1.095 Gün Ham JSON</th><th class="num">1.095 Gün Parquet ZSTD</th><th>Mimari Karar (H1 Eşik Tablosu)</th></tr>
  <tr><td>Mevcut (1×)</td><td class="num">200 olay/s</td><td class="num">800 olay/s</td><td class="num">≈ 2,895 TB</td><td class="num">≈ 0,204 TB</td><td>Test diski boş alanı (279,71 GiB) ham veriye yetmez (9,64× küçük); dağıtık S3 + yedekli küme gerekir</td></tr>
  <tr><td>10× Ölçek</td><td class="num">2.000 olay/s</td><td class="num">8.000 olay/s</td><td class="num">≈ 28,954 TB</td><td class="num">≈ 2,041 TB</td><td>Çok düğümlü Kafka (≥12 bölüm) + dağıtık Spark kümesi + nesne deposu zorunlu</td></tr>
  <tr><td>100× Ölçek</td><td class="num">20.000 olay/s</td><td class="num">80.000 olay/s</td><td class="num">≈ 289,538 TB</td><td class="num">≈ 20,412 TB</td><td>Çok bölgeli S3/Delta, yatay ölçekli MongoDB shard kümesi ve çoklu Spark executor zorunlu</td></tr>
</table>
<p><strong>İlk tıkanacak bileşen:</strong> Donanımımız 4 mantıksal CPU, 15,88 GiB RAM (Docker: 7,70 GiB) ve 279,71 GiB boş disk içerir. Depolamada 2,895 TB ham veri tek diski ilk aşan sınırdır; işlemede ise Z11 tepe yük deneyinde Kafka 774,9 olay/s hızını taşırken Spark Structured Streaming (<code>local[*]</code>) 20,765 s yığın gecikmesiyle ilk tıkanan bileşen olmuştur.</p>

<!-- 5. DEPOLAMA (Z2, Z4, Z7) -->
<h1>5. Depolama: Biçim, Nesne Deposu ve Tablo Biçimi (Z2, Z4, Z7)</h1>

<h2>5.1. Dosya Biçimi ve Sıkıştırma Kodekleri (Z2)</h2>
<p>14 günlük 3.000.000 ham olaydan tekrarlar temizlendikten sonra elde edilen <strong>aynı 2.994.056 kayıt</strong> hem JSONL hem de Snappy, ZSTD ve Gzip kodekli Parquet olarak S3'e yazıldı. Aynı <code>SELECT tur, COUNT(*), SUM(adet) ... GROUP BY tur</code> sorgusu DuckDB'de üçer kez (çalıştırma sırası değiştirilerek) ölçüldü ve sonuçların eşitliği doğrulandı (<code>kanit/z2_format_olcumleri.csv</code>, <code>kanit/z2_kodek_olcumleri.csv</code>).</p>

<p class="tbl-cap">Tablo 3. Aynı 2.994.056 temiz kayıt üzerinde JSONL ve Parquet sıkıştırma kodekleri karşılaştırması (Z2).</p>
<table>
  <tr><th>Biçim / Kodek</th><th class="num">Kayıt</th><th class="num">Boyut (MiB)</th><th class="num">Yazma (s)</th><th class="num">Okuma 1 (s)</th><th class="num">Okuma 2 (s)</th><th class="num">Okuma 3 (s)</th><th class="num">Okuma Ort. (s)</th></tr>
  <tr><td>JSONL (sıkıştırmasız)</td><td class="num">2.994.056</td><td class="num">399,31</td><td class="num">—</td><td class="num">3,15</td><td class="num">2,88</td><td class="num">3,27</td><td class="num"><strong>3,10</strong></td></tr>
  <tr><td>Parquet — Snappy</td><td class="num">2.994.056</td><td class="num">49,24</td><td class="num">8,29</td><td class="num">0,45</td><td class="num">0,60</td><td class="num">0,53</td><td class="num">0,53</td></tr>
  <tr><td><strong>Parquet — ZSTD (Seçilen)</strong></td><td class="num">2.994.056</td><td class="num"><strong>28,16</strong></td><td class="num"><strong>7,25</strong></td><td class="num">0,31</td><td class="num">0,40</td><td class="num">0,30</td><td class="num"><strong>0,34</strong> (0,31*)</td></tr>
  <tr><td>Parquet — Gzip</td><td class="num">2.994.056</td><td class="num">28,89</td><td class="num">18,86</td><td class="num">0,30</td><td class="num">0,51</td><td class="num">0,31</td><td class="num">0,37</td></tr>
</table>
<p style="color:#475569;">*Ayrı JSONL–Parquet ZSTD kıyaslama çalıştırmasında Parquet ZSTD ortalaması 0,31 s ölçülmüştür (JSONL 3,10 s → <strong>9,9× hızlanma</strong> ve <strong>%92,95 boyut azalması</strong>).</p>
<p><strong>Karar:</strong> ZSTD en küçük dosya boyutunu (28,16 MiB), en hızlı yazmayı (7,25 s; Gzip'in 18,86 s'sinin yarısından az) ve en düşük okuma ortalamasını verdiği için seçilmiştir. Ayrıca <code>kanit/explain-1.txt</code> çıktısında <code>PushedFilters: [In(tur, [iade,satis]), IsNotNull(magaza_id), IsNotNull(adet), GreaterThan(adet,0)]</code> ve <code>ReadSchema: struct&lt;adet:bigint,magaza_id:bigint,tur:string&gt;</code> satırları, hem <strong>predicate pushdown</strong> hem de <strong>projection pushdown</strong> (7 sütundan yalnızca 3'ünün okunması) mekanizmalarının fiilen çalıştığını kanıtlamaktadır.</p>

<h2>5.2. Nesne Deposu ve Küçük Dosya Problemi (Z4)</h2>
<p>S3'te üç kova kullanılmıştır: <code>s3://ham/satis/tarih=YYYY-MM-DD/</code> (ham JSONL), <code>s3://islenmis/satis/tarih=YYYY-MM-DD/</code> (Parquet) ve <code>s3://tablolar/</code> (Delta). Tarih bölümlemesi (<code>tarih=</code>) seçilmiştir çünkü toplu analizler son 14 gün veya belirli tarih aralıklarını tarar ve partition pruning ile gereksiz günler hiç okunmaz.</p>
<p>İlk Spark çıktısında 14 gün × 7 parça = <strong>98 küçük Parquet dosyası</strong> (ortalama <strong>0,51 MiB</strong>) oluşmuştur. Her gün tek dosyada birleştirilerek (<code>s3://islenmis/z4_birlestirme/G211210575/</code>) dosya sayısı 98'den <strong>14'e (-%85,71)</strong> indirilmiş ve 5 tekrarlı DuckDB ölçümünde (<code>kanit/z4_performans_olcumleri.csv</code>) ortalama okuma süresi <strong>1,364 s'den 0,750 s'ye</strong> düşmüştür (<strong>1,82× hızlanma</strong>, -%45,0 süre). Nesne deposunda (S3) HDFS'ten farklı olarak <code>LIST</code> çağrısı her nesne için ek maliyet yaratır ve atomik dizin yeniden adlandırma yoktur; bu nedenle çok sayıda küçük dosya ve yarım kalan <code>overwrite</code> işlemleri doğrudan risk oluşturur (Z7'ye bağlanır).</p>

<h2>5.3. Tablo Biçimi: Delta Lake — Time Travel ve Atomik Yazma (Z7)</h2>
<p><code>is/z7_delta_surum_kontrol.py</code> ile <code>s3a://tablolar/z7_2a_satis_gunluk</code> Delta tablosuna ilk 13 gün <strong>Version 0</strong> (2.642.345 olay, 7.926.444 adet), 14. gün (2026-11-25) <code>append</code> ile <strong>Version 1</strong> (2.811.833 olay, 8.434.542 adet) olarak yazılmıştır. <code>DESCRIBE HISTORY</code> iki sürümü doğrulamış, <code>versionAsOf=0</code> ve <code>versionAsOf=1</code> ile zaman yolculuğu okumaları birebir tutmuştur (<code>kanit/z7_deney_ozeti.csv</code>).</p>
<p><strong>Atomik yazma kesinti deneyi:</strong> Aynı 180.372 satırlık (1.706.118 adet) başlangıç verisi ayrı bir Delta tablosu ve düz Parquet klasörüne yazıldı. Ardından 2.994.056 kayıtlık yavaşlatılmış <code>overwrite</code> işlemi çalışırken konteyner <code>docker kill</code> (<code>ExitCode=137</code>) ile yarıda kesildi (Tablo 4):</p>
<p class="tbl-cap">Tablo 4. Atomik yazma kesinti deneyi (<code>docker kill</code>, ExitCode=137) — Delta Lake ve düz Parquet karşılaştırması (Z7).</p>
<table>
  <tr><th>Kontrol</th><th>Delta Lake (<code>z7_2a_atomik_delta</code>)</th><th>Düz Parquet (<code>z7_2a_atomik_parquet</code>)</th></tr>
  <tr><td>Kesinti öncesi veri</td><td>180.372 kayıt · 1.706.118 adet (Version 0)</td><td>180.372 kayıt · 1.706.118 adet</td></tr>
  <tr><td>Kesinti sonrası fiziksel dosya</td><td><strong>2 aktif Parquet dosyası</strong> (yetim: 0)</td><td><strong>0 Parquet dosyası</strong></td></tr>
  <tr><td>Kesinti sonrası Spark okuma</td><td><strong>BAŞARILI</strong> — Version 0 eksiksiz korundu</td><td><strong>BAŞARISIZ</strong> — <code>AnalysisException: UNABLE_TO_INFER_SCHEMA</code></td></tr>
</table>
<p><strong>Tablo biçimi olmasaydı:</strong> S3'te atomik rename olmadığı için düz Parquet <code>overwrite</code> eski dosyaları silip yenilerini tamamlayamadan çöktüğünde tüm tablo okunamaz hâle gelir. Delta'nın <code>_delta_log</code> işlem günlüğü yeni sürüm commit edilmeden okuyucuları eski sürümden ayırmaz. (Not: Bu deney tek yazıcıda atomikliği kanıtlar; donanım arızasına karşı çoklu replika yerine geçmez.)</p>

<!-- 6. BÖLÜMLEME, ÇOĞALTMA, TUTARLILIK (Z3) -->
<h1>6. Bölümleme, Çoğaltma ve Tutarlılık (Z3)</h1>
<ul>
  <li><strong>Bölüm anahtarı ve sıcak nokta ölçümü (Spark hash simülasyonu):</strong> Aday anahtarlar <code>urun_id</code> ve <code>magaza_id</code>'dir. 3.000.000 olayda <code>urun_id</code> Zipf dağılımlıdır (Ürün 1 tek başına %17,34 pay); 6 bölümlü <code>F.pmod(F.abs(F.hash(urun_id)), 6)</code> Spark hash simülasyonunda (2.809.981 geçerli satış/iade olayı, <code>analiz/z3_carpiklik_olcumu.py</code>) en dolu/ortalama oranı <strong>1,69×</strong> bulunmuştur. <code>magaza_id</code> 20 farklı değer alır (en yoğun M10: %10,74, en düşük M8: %3,55; maks/min = 3,02×); 8 bölümde Spark <code>repartition(8, "magaza_id")</code> hash simülasyonunda (2.811.833 olay, <code>kanit/z5_partition_dagilimi.csv</code>) en dolu/ortalama <strong>1,71×</strong> (601.741 / 351.479) bulunmuştur. <em>Ölçüm kapsamı ayrımı:</em> <strong>1,69×</strong> ve <strong>1,71×</strong> değerleri gerçek Kafka broker bölüm/offset dağılımı ölçümü değil, <strong>Spark hash simülasyonunda bulunmuştur</strong> (Kafka'nın Murmur2 bölümleyicisinden ayrıdır; ayrıca Tablo 5'teki <code>hash(magaza_id)</code> 2,57× değeri <code>abs(hash)</code> fonksiyonunun boş bölüm üretmesinden, 1,71× ise Spark <code>repartition</code> işaretli hash modülünden kaynaklanır).</li>
  <li><strong>Sıcak nokta çözümü — Önce / Sonra ölçümü (<code>analiz/z3_carpiklik_olcumu.py</code> → <code>kanit/z3_tuzlama_olcumu.csv</code>):</strong> Aynı <strong>2.809.981</strong> geçerli satış/iade olayı ve aynı <strong>8 bölüm</strong> (ortalama 351.247,6 kayıt/bölüm) üzerinde ham anahtarlar ile bileşik anahtar (<code>magaza_id_urun_id</code>) ve deterministik tuzlama (<code>urun_id_salt</code>, 0–7) karşılaştırılmıştır (Tablo 5). Bileşik anahtar çarpıklığı <strong>2,65× → 1,48× (-%44,1)</strong>, tuzlama ise <strong>2,65× → 1,16× (-%56,0)</strong> düzeyine indirmiş ve <code>magaza_id</code>'deki boş bölüm (0 kayıt) sorununu ortadan kaldırmıştır. İki aşamalı toplulaştırma (tuzlu ara toplam → nihai ürün toplamı) doğrulamasında toplam <strong>2.809.981 olay</strong>, <strong>8.069.868 satış adedi</strong>, <strong>359.086 iade adedi</strong> ve <strong>8.588.765.800,54 TL</strong> net ciro birebir korunmuştur.</li>
</ul>
<div class="keep-block">
<p class="tbl-cap">Tablo 5. Z3 sıcak nokta (hotspot) çözümü — aynı 8 bölümde önce/sonra dağılım ölçümü (2.809.981 olay, <code>kanit/z3_tuzlama_olcumu.csv</code>).</p>
<table>
  <colgroup><col style="width:32%"><col style="width:16%"><col style="width:16%"><col style="width:16%"><col style="width:20%"></colgroup>
  <thead><tr><th>Bölümleme Stratejisi (8 Bölüm)</th><th class="num">En Dolu</th><th class="num">En Az</th><th class="num">Ortalama</th><th class="num">En Dolu / Ort.</th></tr></thead>
  <tbody>
  <tr><td>Önce: <code>hash(urun_id)</code></td><td class="num">929.573</td><td class="num">120.442</td><td class="num">351.248</td><td class="num"><strong>2,65×</strong></td></tr>
  <tr><td>Önce: <code>hash(magaza_id)</code></td><td class="num">904.428</td><td class="num">0</td><td class="num">351.248</td><td class="num"><strong>2,57×</strong></td></tr>
  <tr><td>Sonra 1: Bileşik <code>magaza_id_urun_id</code></td><td class="num">519.420</td><td class="num">277.751</td><td class="num">351.248</td><td class="num"><strong>1,48×</strong> (-%44,1)</td></tr>
  <tr><td><strong>Sonra 2: Tuzlama <code>urun_id_salt(0..7)</code></strong></td><td class="num"><strong>409.179</strong></td><td class="num"><strong>288.372</strong></td><td class="num">351.248</td><td class="num"><strong>1,16× (-%56,0)</strong></td></tr>
  </tbody>
</table>
</div>
<ul>
  <li><strong>Çoğaltma düzeni:</strong> Kitte Kafka <code>RF=1</code>, SeaweedFS 1 kopya, MongoDB 1 düğümdür. Üretimde Kafka <code>RF=3</code> (<code>min.insync.replicas=2</code>), S3 ≥3 kopya/erasure coding, MongoDB 3 düğümlü Replica Set (<code>w: "majority"</code>) seçilmelidir; böylece tek düğüm arızasında veri kaybı ve kesinti önlenir.</li>
  <li><strong>Tutarlılık (CAP / PACELC):</strong> Stok takibinde yanlış pozitif/negatif satış riskine karşı Kafka ve MongoDB yazma yolunda <strong>C (Tutarlılık)</strong> önceliklidir (<strong>PC/EC</strong>); ağ bölünmesinde yetersiz ISR ile yazmayı reddetmek, yanlış stok üretmekten iyidir. Pano okumaları ise 30 s tetikleme ile <strong>eventual / near-real-time</strong> gecikme toleransına sahiptir.</li>
  <li><strong>İdempotentlik:</strong> 3.000.000 ham olayda <strong>5.944 birebir tekrar</strong> (%0,1981) ölçülmüştür (ayrıca <code>siparis_id+tur</code> bazında 6.934 eşleşme gözlenmiştir). Tekrar gelen bir satış olayı stoktan iki kez düşülmemelidir. Toplu hatta <code>dropDuplicates()</code>, akış hattında ise watermark uyumlu <code>dropDuplicates(["olay_zamani","siparis_id","magaza_id","urun_id","adet","birim_fiyat","tur"])</code> ve MongoDB <code>ReplaceOne({{"_id": "magaza_urun"}}, upsert=True)</code> ile idempotentlik sağlanmıştır.</li>
</ul>

<!-- 7. TOPLU HAT (Z5) -->
<h1>7. Toplu Hat: Spark Batch (Z5)</h1>
<p>İki toplu soru hem birleşik giriş noktası olan <code>is/toplu_is.py</code> içinde hem de ölçümlü deney betiklerinde <code>s3a://islenmis/satis/</code> (2.994.056 temiz olay) ile <code>urunler.csv</code> (500 ürün) ve <code>magazalar.csv</code> (20 mağaza) boyut tabloları birleştirilerek cevaplanmıştır:</p>
<ul>
  <li><strong>Batch 1 (<code>is/z5_batch1_urun_kategori.py</code>):</strong> 2.691.916 geçerli satış, <strong>8.075.059 toplam satış adedi</strong>. En çok satan ürün <strong>Ürün 1 (kozmetik, 1.400.292 adet)</strong>, en büyük kategori <strong>kozmetik (2.733.133 adet, %33,8)</strong>.</li>
  <li><strong>Batch 2 (<code>is/z5_batch2_iade_orani.py</code>):</strong> 2.811.833 geçerli satış/iade olayı. Ağırlıklı ortalama iade oranı <strong>%4,450</strong>; en yüksek <strong>Mağaza 15 (Konya, %4,603)</strong>, en düşük <strong>Mağaza 2 (Sakarya, %4,325)</strong>.</li>
</ul>

<h2>7.1. Fiziksel Plan (<code>kanit/explain-1.txt</code>) ve Exchange Yorumu</h2>
<p><code>is/z5_explain_ve_ui.py</code> çıktısındaki nihai fiziksel plan (<code>kanit/explain-1.txt</code>, Ek B) aşağıdan yukarıya şu aşamalardan oluşur:</p>
<ol>
  <li><strong>Scan parquet (1) → ColumnarToRow (2) → Filter (3) → Project (4):</strong> <code>PushedFilters: [In(tur,[iade,satis]), IsNotNull(magaza_id), IsNotNull(adet), GreaterThan(adet,0)]</code> ve <code>ReadSchema: struct&lt;adet:bigint,magaza_id:bigint,tur:string&gt;</code> ile yalnızca 3 sütun okunur ve <code>stok_girisi</code>/boş kayıtlar en altta elenir.</li>
  <li><strong>Scan csv (5) → Filter (6) → Project (7) → BroadcastExchange (8) → BroadcastQueryStage (9) → BroadcastHashJoin (10) → Project (11):</strong> 20 satırlık <code>magazalar.csv</code> (<code>1024,2 KiB</code>, 20 satır) tüm executor'lara yayınlanır; böylece 2,81 milyon satırlık olay tablosu için <strong>join shuffle (Exchange) tamamen ortadan kalkar</strong>.</li>
  <li><strong>HashAggregate (12) → Exchange (13) → ShuffleQueryStage (14) → AQEShuffleRead (15) → HashAggregate (16):</strong> İlk <code>HashAggregate</code> (map-side combiner) 2,81 milyon satırı her bölümde 20 mağaza ara toplamına (toplam 80 ara satır; plan istatistiği <code>5,1 KiB</code>, Spark UI disk shuffle yazması <code>6,2 KiB</code>) indirir. <code>Exchange (13)</code>, <code>groupBy("magaza_id","sehir","metrekare")</code> için zorunlu <code>hashpartitioning(..., 20)</code> shuffle'ıdır; AQE bunu <code>AQEShuffleRead (15)</code> ile tek bölüme birleştirir (<code>coalesced</code>).</li>
  <li><strong>Project (17) → Exchange (18) → ShuffleQueryStage (19) → AQEShuffleRead (20) → Sort (21):</strong> <code>Project (17)</code> iade oranını hesaplar; ardından <code>orderBy(desc("iade_orani_yuzde"))</code> nedeniyle <code>Exchange (18)</code> (<code>rangepartitioning(..., 20)</code>, yalnızca 20 satır, <code>1464,0 B</code>) oluşur ve AQE tek bölümde <code>Sort (21)</code> ile sonucu sıralar.</li>
</ol>

<div class="fig">
  <img src="{img_spark_stages}" alt="Spark UI Stages">
  <div class="cap">Şekil 2a. Spark UI (<code>http://localhost:4040/stages/</code>): 8 tamamlanan aşama, Stage 4 (4 görev, 15,3 MiB → 6,2 KiB shuffle) ve AQE ile 1 göreve düşen aşamalar (<code>kanit/spark-ui-stages.png</code>).</div>
</div>
<div class="fig">
  <img src="{img_spark_tasks}" alt="Spark UI Task Duration Distribution">
  <div class="cap">Şekil 2b. Spark UI Stage 4 görev süresi dağılımı (<code>kanit/spark-ui-task-dist.png</code>): 4 görevde süre 11–12 s (medyan 12 s, GC 0,1 s), giriş 3,4–4,1 MiB, shuffle yazma 1,5–1,6 KiB (dengeli dağılım).</div>
</div>

<div class="keep-block">
<h2>7.2. Ölçümlü Performans Kararı (Önce / Sonra)</h2>
<p>Aynı 2.811.833 geçerli olaylık Join + Aggregation + Sort sorgusu üzerinde üçer tekrarlı kontrollü ölçümler yapılmıştır (<code>kanit/z5_gercek_sorgu_kiyas.csv</code>, <code>kanit/z5_auto8_auto20_sonuc.csv</code>; Tablo 6):</p>
<p class="tbl-cap">Tablo 6. Z5 toplu sorgu (Join + Aggregation + Sort, 2.811.833 olay) 3 tekrarlı performans karşılaştırması.</p>
<table>
  <colgroup><col style="width:36%"><col style="width:12%"><col style="width:12%"><col style="width:12%"><col style="width:14%"><col style="width:14%"></colgroup>
  <thead><tr><th>Strateji</th><th class="num">T1 (s)</th><th class="num">T2 (s)</th><th class="num">T3 (s)</th><th class="num">Ort. (s)</th><th class="num">Medyan</th></tr></thead>
  <tbody>
  <tr><td>Sort Merge Join (<code>shuffle=20</code>, AQE kapalı) — Önce</td><td class="num">27,227</td><td class="num">18,163</td><td class="num">10,873</td><td class="num">18,754</td><td class="num">18,163</td></tr>
  <tr><td>Sort Merge Join (<code>shuffle=8</code>, AQE kapalı)</td><td class="num">17,049</td><td class="num">16,683</td><td class="num">12,078</td><td class="num">15,270</td><td class="num">16,683</td></tr>
  <tr><td>AUTO + AQE (<code>shuffle=8</code>)</td><td class="num">9,765</td><td class="num">7,260</td><td class="num">10,931</td><td class="num">9,319</td><td class="num">9,765</td></tr>
  <tr><td><strong>AUTO + AQE (<code>shuffle=20</code>, Broadcast) — Sonra</strong></td><td class="num"><strong>7,949</strong></td><td class="num"><strong>8,431</strong></td><td class="num"><strong>6,713</strong></td><td class="num"><strong>7,698</strong></td><td class="num"><strong>7,949</strong></td></tr>
  </tbody>
</table>
</div>
<p><strong>Sonuç:</strong> <code>BroadcastHashJoin + AQE (shuffle=20)</code>, büyük tablo shuffle'ını kaldırarak Sort Merge'e göre <strong>2,44×</strong>, <code>AUTO8</code>'e göre ise <strong>%17,4</strong> daha hızlı ortalama süre sağlamıştır.</p>

<!-- 8. AKIŞ HATTI (Z8) -->
<h1>8. Akış Hattı: Kafka ve Spark Structured Streaming (Z8)</h1>
<ul>
  <li><strong>Konu tasarımı:</strong> Tepe yük (800 olay/s) ve 4 çekirdekli ortam için izole <strong>6 bölümlü</strong> <code>satislar-z8</code> konusu oluşturuldu (<code>kanit/kafka_topic_satislar_z8.txt</code>; orijinal 3 bölümlü <code>satislar</code> korundu). Anahtar <code>urun_id</code>'dir; sıralama yalnızca bölüm içinde geçerlidir.</li>
  <li><strong>Üretici ayarları:</strong> Varsayılan <code>acks=all</code> ve <code>enable.idempotence=True</code> korunmuştur. Ağ yeniden denemelerinde çift yazımı engeller; bedeli küçük bir lider onay gecikmesidir ancak stok/ciro doğruluğu için gereklidir.</li>
  <li><strong>Çelişen senaryo koşulları (120 s uyarı ↔ 30 dk geç veri ↔ 0 kayıp) ve watermark seçimi:</strong> Gerçekleşmesinden 30 dakika sonra sisteme ulaşan bir olay için <em>olay zamanından</em> itibaren 120 saniye içinde uyarı üretmek fiziksel olarak imkânsızdır. Bu nedenle iki katmanlı strateji uygulanmıştır: (1) <strong>Hız katmanı</strong> (<code>is/akis_iskelet.py</code>, varsayılan <code>--watermark "30 minutes"</code> ve <code>--tetikleme "30 seconds"</code>, <code>outputMode("update")</code>; kod tabanında 35 dk varsayılan ayar yoktur) gelen olayları <em>varış zamanından</em> itibaren 30 s tetikleme periyodu tasarım hedefiyle (beklenen davranış ~30–60 s; uçtan uca uyarı gecikmesi ayrıca ölçülmemiştir) MongoDB/panoya yansıtmayı hedefler; (2) <strong>Temizlenmiş olay arşivi</strong> (<code>--ham-arsiv</code>) geçerli olayları (<code>dropna</code> ve <code>adet&gt;0, birim_fiyat&gt;0</code> sonrası; kirli Kafka kayıtları hariç) watermark düşürmesi olmadan S3 Parquet'e saklar. Deney betiği (<code>is/z8_watermark_deney.py</code>) geç veri kaybını somutlaştırmak için kısa <code>2 minutes</code> ve senaryo uyumlu <code>30 minutes</code> watermark değerlerini karşılaştırır.</li>
  <li><strong>Tekrar giderme düzeltmesi:</strong> <code>uretici.py</code> her çalıştırmada <code>siparis_id</code>'yi <code>S000000001</code>'den başlattığı için yalnızca <code>["siparis_id","tur"]</code> kullanmak yeni olayları silebilmekteydi. Anahtar <code>["olay_zamani","siparis_id","magaza_id","urun_id","adet","birim_fiyat","tur"]</code> yapılarak hem state watermark ile sınırlandı hem de <code>bsm461_keytest</code> testinde 7 ham mesajdan (1 birebir tekrar + farklı zamanda aynı <code>siparis_id</code> kullanan 2 yeni olay) tam 6 tekil olay korundu.</li>
</ul>

<h2>8.1. Watermark ve Geç Veri Deneyi (<code>kanit/z8_watermark_deney.txt</code>)</h2>
<p>Aynı hız ve sürede (<code>--hiz 50 --sure 30</code>; üretici bildirimi: 1.500 olay) iki geç veri oranı test edildi. Üretici tekrar olayları "gönderilen" sayısına katmadığı için Kafka'da <strong>1.507</strong> mesaj gözlenmiştir (aradaki <strong>7</strong> mesaj tekrar olayıdır; Tablo 7):</p>
<p class="tbl-cap">Tablo 7. Z8 watermark ve geç veri deneyi sonuçları (<code>--hiz 50 --sure 30</code>, 1.507 Kafka mesajı).</p>
<table>
  <tr><th>Deney</th><th>Geç / WM</th><th class="num">Kafka / Tekil</th><th class="num">WM Atılan</th><th class="num">Kayıp (%)</th><th class="num">Temiz Arşiv</th></tr>
  <tr><td><code>wm15_2m</code></td><td>%15 · 2 dk</td><td class="num">1.507 / 1.498</td><td class="num">134</td><td class="num">%8,95</td><td class="num"><strong>1.498</strong></td></tr>
  <tr><td><code>wm30_2m</code></td><td>%30 · 2 dk</td><td class="num">1.507 / 1.498</td><td class="num">243</td><td class="num">%16,22</td><td class="num"><strong>1.498</strong></td></tr>
  <tr><td><code>wm15_30m</code></td><td>%15 · 30 dk</td><td class="num">1.507 / 1.498</td><td class="num"><strong>0</strong></td><td class="num"><strong>%0,00</strong></td><td class="num">—*</td></tr>
</table>
<p style="color:#475569;">*<code>wm15_30m</code> koşumunda <code>--ham-arsiv</code> etkinleştirilmemiştir (<code>kanit/z8_watermark_deney.txt</code>: <code>ham_arsiv_uzlastirilan_tekil: null</code>); 30 dk watermark altında 0 olay atıldığından 1.498/1.498 geçerli tekil olay doğrudan pencereye girmiştir.</p>
<p><strong>Gerçek akış S3 çıktısı ↔ temizlenmiş arşiv uzlaştırması (<code>analiz/z8_uzlastirma.py</code> → <code>kanit/z8_uzlastirma_sonuc.csv</code>):</strong> Temizlenmiş arşivde 1.498 tekil olayın bulunması canlı akış penceresinde kayıp olmadığı anlamına gelmez ve mevcut arşiv yalnızca temizlenmiş geçerli olayları tutar (kirli Kafka mesajlarını değil). <code>analiz/z8_uzlastirma.py</code>, Spark Streaming'in <code>append</code> modunda S3'e kapattığı pencereleri doğrudan temizlenmiş arşivle <code>(pencere_baslangic, magaza_id)</code> düzeyinde karşılaştırmıştır: <code>wm15_2m</code>'de aynı 26 kapalı pencerede akış S3 <strong>89 işlem / 246.490,12 TL</strong> üretirken arşiv yeniden hesabı <strong>206 işlem / 552.501,56 TL</strong> vermiştir (<strong>kesin kapalı pencere farkı: +117 işlem, +306.011,44 TL</strong>; tüm 32 açık+kapalı pencerede 1.498 olay / 4.187.905,55 TL). <code>wm30_2m</code>'de ise aynı 28 kapalı pencerede akış S3 <strong>173 işlem / 454.565,28 TL</strong> üretirken arşiv <strong>411 işlem / 1.130.349,49 TL</strong> vermiştir (<strong>kesin fark: +238 işlem, +675.784,21 TL</strong>). Bu uzlaştırma watermark kaynaklı geç veri kaybını analitik sonuçta telafi eder; ancak broker çökmesi gibi arızalara karşı koşulsuz küresel sıfır kayıp garantisi sağlamaz.</p>

<h2>8.2. S3 Yeniden Başlatma ve Teslim Garantisi Deneyi (<code>kanit/z8_restart_deney.txt</code>)</h2>
<p><code>satislar-z8-restart</code> konusunda Parti 1 (100 tekil + 5 tekrar + 1 watermark olayı = 106 mesaj) <code>--cikti s3</code> ile işlenip akış durduruldu; ardından Parti 2 (106 mesaj) gönderildi ve akış <strong>aynı S3 checkpoint</strong> (<code>s3a://islenmis/_checkpoint/z8_restart_s3_v1/</code>) ile yeniden başlatıldı. Sonuçta S3 Parquet'te 3 pencerede tam <strong>201 tekil işlem</strong> (<code>100 + 1 + 100</code>) ve <strong>20.010,00 TL</strong> net ciro doğrulandı (bu kontrollü yeniden başlatma deneyinde <strong>0 kayıp, 0 çift sayım</strong>). Böylece checkpoint + FileStreamSink commit log (S3) ve checkpoint + idempotent <code>ReplaceOne</code> (MongoDB) ile uygulama katmanında <strong>etkili tam-bir-kez (effectively-once)</strong> davranış test kapsamında kanıtlandı.</p>

<!-- 9. SERVİS DEPOSU VE PANO (Z6, Z9) -->
<h1>9. Servis Deposu (Z6) ve Pano (Z9)</h1>
<p class="tbl-cap">Tablo 8. Z6 MongoDB servis deposu erişim desenleri, gecikme hedefleri ve 1.000 sorguluk <code>IXSCAN</code> ölçümü.</p>
<table>
  <tr><th>Erişim Deseni</th><th>Sorgu</th><th>Sıklık</th><th class="num">Hedef</th><th class="num">Ölçülen p99</th></tr>
  <tr><td>Kritik stok uyarı listesi</td><td><code>stok_durumu.find({{kritik_mi: true}}).sort({{mevcut_stok: 1}}).limit(20)</code></td><td>30 s (pano)</td><td class="num">≤ 200 ms</td><td class="num" rowspan="2" style="vertical-align:middle;"><strong>7,55 ms</strong><br>(p50: 2,23 ms<br>p95: 4,51 ms)</td></tr>
  <tr><td>En yüksek cirolu 10 mağaza</td><td><code>saatlik_ciro.find().sort({{net_satis_cirosu: -1}}).limit(10)</code></td><td>30 s (pano)</td><td class="num">≤ 200 ms</td></tr>
</table>
<p><strong>Seçim ve Veri Modeli:</strong> Her iki sorgu da belirli bir mağaza-ürün veya mağaza-pencere belgesini hızlı okuyup güncellemek (idempotent upsert) istediği için <strong>MongoDB 7.0.48</strong> seçilmiştir. İlk sürümde <code>stok_durumu</code> anahtarı yalnızca <code>urun_id</code> olduğu için 20 mağaza birbirinin üzerine yazmaktaydı; bu hata bileşik <code>_id = "magaza_id_urun_id"</code> anahtarıyla giderilmiş ve <code>bsm461_keytest</code>'te aynı ürün için iki mağazanın bağımsız saklandığı kanıtlanmıştır. <code>satislar-z8</code> (4.500 olay) sonrası MongoDB'de <strong>1.883</strong> stok belgesi (20 mağaza, 7 kritik) ve <strong>40</strong> saatlik ciro belgesi oluşmuştur. <code>explain()</code> çıktısında her iki sorgunun da <code>LIMIT → FETCH → </code><strong><code>IXSCAN</code></strong> (<code>kritik_mi_1_mevcut_stok_1</code> ve <code>net_satis_cirosu_-1</code>; <code>COLLSCAN</code> yok) kullandığı doğrulanmıştır; 1.000 yinelemeli ölçümde (<code>analiz/servis_ve_pano.py</code>, her yinelemede iki pano sorgusu birlikte) <strong>p50 = 2,23 ms</strong>, <strong>p95 = 4,51 ms</strong>, <strong>p99 = 7,55 ms</strong> (11.12.2026 yük altındaki canlı doğrulamada p99 = 40,80 ms ≤ 200 ms) ölçülmüştür.</p>
<p><strong>Shard anahtarı riski:</strong> Üretimde monoton artan <code>olay_zamani</code> veya <code>siparis_id</code> shard anahtarı seçilirse tüm yeni yazmalar son shard'da toplanarak sıcak nokta (hotspot) yaratır; bunun yerine <code>{{magaza_id: 1, urun_id: "hashed"}}</code> bileşik karma anahtarı kullanılmalıdır.</p>

<div class="fig">
  <img src="{img_z9_pano}" alt="Z9 Pano">
  <div class="cap">Şekil 3. Z9 Pano (<code>kanit/z9_pano.png</code>): Veri kaynağı MongoDB <code>bsm461_satis</code> (Spark Streaming ile 30 s tetiklemeli güncellenir). Sol: kritik eşik (&lt;20) altındaki 7 mağaza-ürün; Sağ: mağaza bazında en yüksek net satış cirosu (M10 ve M3 lider). <em>Not:</em> Sol paneldeki 4 negatif stok değeri (M5-U1: -76, M3-U4: -15, M1-U1: -6, M6-U1: -2) gerçek bir eksi-stok/backorder politikasından değil, <code>uretici.py</code>'nin mevcut stoğu denetlemeden sentetik Zipf satışları üretmesinden (<code>U1</code> başlangıç=81, <code>U4</code>=44) ve <code>akis_iskelet.py</code>'nin <code>baslangic + net_stok_degisimi</code> toplamını sıfırda kesmemesinden kaynaklanır; tarihi ölçüm şeffaflık gereği korunmuştur.</div>
</div>

<!-- 10. VERİ KALİTESİ VE BULGULAR (Z10) -->
<h1>10. Veri Kalitesi ve Bulgular (Z10)</h1>
<h2>10.1. KVKK Değerlendirmesi (<code>kanit/kvkk_notu.md</code>)</h2>
<p>Veri sözlüğündeki 7 alan (<code>olay_zamani, siparis_id, magaza_id, urun_id, adet, birim_fiyat, tur</code>) incelenmiştir. Ad-soyad, telefon, e-posta, T.C. kimlik veya IP adresi gibi doğrudan kişisel tanımlayıcı bulunmamaktadır. Ancak <code>siparis_id</code> başka sistemlerdeki müşteri kayıtlarıyla eşleştirilirse <em>dolaylı tanımlayıcı</em> hâline gelebilir. Bu nedenle veri minimizasyonu uygulanmış, müşteri bilgileri hatta alınmamış, herkese açık depoya ham olay dosyası konulmamış ve rapor/grafiklerde yalnızca toplulaştırılmış sonuçlar kullanılmıştır. Bu bölüm sentetik şema için teknik bir ön değerlendirmedir; tek başına üretim ortamında hukuki KVKK uyumluluğu beyanı yerine geçmez.</p>

<div class="keep-block">
<h2>10.2. Kirli ve Tekrar Eden Veri Sayımı (3.000.000 Ham Kayıt — <code>kanit/z10_veri_kalitesi.csv</code>)</h2>
<p class="tbl-cap">Tablo 9. Z10 ham veri (3.000.000 JSONL kaydı) tekrar ve kirli kayıt dağılımı ile temizleme politikaları.</p>
<table>
  <colgroup><col style="width:19%"><col style="width:9%"><col style="width:9%"><col style="width:11%"><col style="width:10%"><col style="width:42%"></colgroup>
  <thead><tr><th>Kusur / Alan</th><th class="num">Eksik</th><th class="num">Null</th><th class="num">Toplam</th><th class="num">Oran (%)</th><th>Uygulanan Politika ve Gerekçe</th></tr></thead>
  <tbody>
  <tr><td>Birebir Tekrar</td><td class="num">—</td><td class="num">—</td><td class="num"><strong>5.944</strong></td><td class="num">0,1981</td><td><code>dropDuplicates</code> ile ayıklandı (çift satış/stok düşümünü önler)</td></tr>
  <tr><td><code>olay_zamani</code></td><td class="num">0</td><td class="num">0</td><td class="num">0</td><td class="num">0,0000</td><td>Zorunlu zaman damgası (bozuk kayıt yok)</td></tr>
  <tr><td><code>siparis_id</code></td><td class="num">505</td><td class="num">489</td><td class="num">994</td><td class="num">0,0331</td><td>Akışta elenir; toplu analizde anahtar dışı alan</td></tr>
  <tr><td><code>magaza_id</code></td><td class="num">496</td><td class="num">464</td><td class="num">960</td><td class="num">0,0320</td><td>Mağaza sorgularında (B2/S1/S2) <code>isNotNull</code> ile elenir</td></tr>
  <tr><td><code>urun_id</code></td><td class="num">503</td><td class="num">489</td><td class="num">992</td><td class="num">0,0331</td><td>Ürün/kategori join'inde (B1/S1) <code>isNotNull</code> ile elenir</td></tr>
  <tr><td><code>adet</code></td><td class="num">479</td><td class="num">536</td><td class="num">1.015</td><td class="num">0,0338</td><td><code>adet &gt; 0</code> filtresiyle elenir (miktar toplamını korur)</td></tr>
  <tr><td><code>birim_fiyat</code></td><td class="num">480</td><td class="num">501</td><td class="num">981</td><td class="num">0,0327</td><td>Ciro hesaplarında (S2) <code>birim_fiyat &gt; 0</code> ile elenir</td></tr>
  <tr><td><code>tur</code></td><td class="num">537</td><td class="num">518</td><td class="num">1.055</td><td class="num">0,0352</td><td>Geçerli tür filtresi (<code>satis/iade/stok_girisi</code>) ile elenir</td></tr>
  <tr><th>Toplam Kirli</th><th class="num">3.000</th><th class="num">2.997</th><th class="num"><strong>5.997</strong></th><th class="num"><strong>0,1999</strong></th><th>Ham verinin ~%0,20'si (adet≤0, birim_fiyat≤0 veya geçersiz tür: 0); ham kova korunur, sorguda elenir</th></tr>
  </tbody>
</table>
<p style="color:#475569;"><strong>Kesişim ve payda notu:</strong> <code>analiz/z10_veri_kalitesi.py</code>, birebir tekrarları (5.944) ve eksik/null alanlı kirli kayıtları (5.997) 3.000.000 ham satırın tamamı üzerinde bağımsız sayar; iki küme ayrık değildir. Canlı denetimde <strong>11 kaydın hem tekrar hem kirli</strong> olduğu doğrulanmıştır; dolayısıyla 2.994.056 tekil kayıt içinde <strong>5.986 tekil kirli kayıt</strong> ve <strong>2.988.070 tamamen temiz tekil kayıt</strong> bulunmaktadır.</p>
</div>

<h2>10.3. Toplu Analiz Grafikleri ve Bulgular</h2>
<div class="fig">
  <img src="{img_z10_b1}" alt="Batch 1 Grafiği">
  <div class="cap">Şekil 4. Toplu Soru 1 (<code>kanit/z10_batch1_urun_kategori.png</code>). <strong>Bulgu:</strong> 14 günde toplam 8.075.059 adet satışın %33,8'i kozmetik kategorisinden (2.733.133 adet) ve tek başına %17,3'ü Ürün 1'den (1.400.292 adet) gelmiştir (belirgin Zipf çarpıklığı).</div>
</div>
<div class="fig">
  <img src="{img_z10_b2}" alt="Batch 2 Grafiği">
  <div class="cap">Şekil 5. Toplu Soru 2 (<code>kanit/z10_batch2_iade_oranlari.png</code>). <strong>Bulgu:</strong> 20 mağazada ağırlıklı ortalama iade oranı %4,450 olup, en yüksek oranlı Mağaza 15 (Konya, %4,603) ile en düşük oranlı Mağaza 2 (Sakarya, %4,325) arasında yalnızca 0,278 puanlık dar bir fark gözlenmiştir.</div>
</div>

<!-- 11. BU SİSTEM NEREDE KIRILIR? (Z11 — %20) -->
<h1 class="pb">11. Bu Sistem Nerede Kırılır? (Z11 — Notun %20'si)</h1>
<p>Her dağıtık sistem belirli sınırlar altında kırılır. Aşağıda kurduğumuz hattın dört gerçek kırılma noktası (Tablo 10) ve bunlardan <strong>ikisi üzerinde doğrudan yürütülen gerçek kırılma deneylerinin</strong> ham kanıtları yer almaktadır (ayrıca Z7'de üçüncü bir gerçek kesinti deneyi yapılmıştır).</p>

<p class="tbl-cap">Tablo 10. Z11 sistemin kırılma noktaları, tetikleyiciler, gözlenen belirtiler ve üretim ortamı önlemleri.</p>
<table>
  <tr><th style="width:19%;">Kırılma Noktası</th><th style="width:20%;">Tetikleyen Ne?</th><th style="width:29%;">Belirtisi — Neye Bakınca Görürsünüz?</th><th style="width:32%;">Gerçek Sistemde Ne Yaparsınız?</th></tr>
  <tr><td><strong>1. Tek Kafka Broker (<code>RF=1</code>)</strong><br><em>(Deney 1)</em></td><td><code>docker compose stop kafka</code> veya broker disk/ağ çökmesi</td><td>Üreticide 10/10 <code>KafkaError&#123;_MSG_TIMED_OUT&#125;</code> (5 s) ve DNS hatası; Spark Streaming okuma durur</td><td>En az 3 broker, <code>RF=3</code>, <code>min.insync.replicas=2</code>, üretici tarafında disk tamponu / yeniden deneme ve DLQ</td></tr>
  <tr><td><strong>2. Tek Makine Spark Streaming + %50 Geç Veri</strong><br><em>(Deney 2)</em></td><td>4× tepe yük (800 olay/s) ve <code>--gec-orani 0.50</code></td><td><code>ProcessingTimeExecutor: Current batch is falling behind</code> (20,765 s); 90 s'de 12.033 mesajın 6.851'i işlenir, 2.942 olay WM'de atılır</td><td>Çok düğümlü Spark kümesi (≥6 executor çekirdeği), dinamik ölçekleme, <code>--ham-arsiv</code> + periyodik toplu uzlaştırma</td></tr>
  <tr><td><strong>3. Düz Parquet <code>overwrite</code> + Tek S3</strong><br><em>(Z7 Deneyi)</em></td><td>Yazma sırasında <code>docker kill</code> (ExitCode 137) veya SeaweedFS arızası</td><td>Parquet klasöründe 0 dosya kalır; <code>AnalysisException: UNABLE_TO_INFER_SCHEMA</code> ile tüm sorgular çöker</td><td>Zorunlu Delta Lake (<code>_delta_log</code> atomik commit) ve çok düğümlü erasure-coded S3 nesne deposu</td></tr>
  <tr><td><strong>4. Tek MongoDB + Monoton Shard Anahtarı</strong></td><td>MongoDB çökmesi veya yüksek eşzamanlı yazma / eksik indeks</td><td><code>ServerSelectionTimeoutError</code> veya <code>COLLSCAN</code> ile p99 &gt; 200 ms aşımı</td><td>3 düğümlü MongoDB Replica Set (<code>w:majority</code>), bileşik <code>IXSCAN</code> indeksleri ve hashed shard anahtarı</td></tr>
</table>

<h2>11.1. Gerçek Kırılma Deneyi 1 — Kafka Broker Kesintisi (<code>kanit/kirilma-deneyi-kafka.log</code>)</h2>
<ul>
  <li><strong>Deney akışı:</strong> İzole <code>satislar-z11-kafka</code> (6 bölüm, RF=1) konusuna önce 10 olay başarıyla gönderildi. Ardından <code>docker compose stop kafka</code> ile broker durduruldu ve <code>acks=all, enable.idempotence=True, message.timeout.ms=5000</code> ayarlı üretici ile 10 mesaj gönderilmeye çalışıldı. Sonrasında <code>docker compose start kafka</code> ile broker yeniden başlatılıp 10 olay daha gönderildi.</li>
  <li><strong>Ne gördük ve neye bakınca gördük?</strong> Kesinti sırasında üreticinin 10 gönderim denemesinin <strong>10/10'u 5,00 saniyede başarısız oldu</strong> (<code>KafkaError&#123;code=_MSG_TIMED_OUT, val=-192, str="Local: Message timed out"&#125;</code> ve <code>Failed to resolve 'kafka:29092'</code>) ve broker onayı almadı. <code>start</code> sonrası broker ~2 s'de döndü, <code>Broker: Coordinator load in progress: retrying</code> uyarısını idempotent üretici otomatik aştı. <code>kafka-get-offsets.sh</code> toplam <strong>20 saklanan mesaj</strong> (<code>2+2+0+4+6+6</code>) gösterdi: kesinti öncesi Kafka'nın onayladığı 10 mesaj <code>kafka-veri</code> hacminde korundu, kurtarma sonrası 10 yeni mesaj başarıyla yazıldı; başarısız olan 10 gönderim denemesinin yeniden iletildiği ise deneyde kanıtlanmamıştır. Dolayısıyla hizmetin geri dönmesi (~2 s), üreticinin kesinti sırasında göndermeyi denediği tüm olayların kurtarılacağını garanti etmez (okunabilir kopya: <code>kanit/kirilma-deneyi-kafka-okunabilir.txt</code>).</li>
  <li><strong>Gerçek sistemde yanıt:</strong> 3 broker + <code>RF=3</code> + <code>min.insync.replicas=2</code> kurulur; tek broker düştüğünde yeni lider saniyeler içinde devralır ve 0 mesaj kaybı sağlanır.</li>
</ul>

<h2>11.2. Gerçek Kırılma Deneyi 2 — Tepe Yük (800 olay/s) + %50 Geç Veri (<code>kanit/kirilma-deneyi-stres.log</code>)</h2>
<ul>
  <li><strong>Deney akışı:</strong> Senaryo tepe yükü olan <strong>800 olay/s</strong> hızında 15 saniye boyunca ve <strong>%50 geç veri</strong> (<code>--gec-orani 0.50 --gec-en-fazla-dk 30</code>) ile <code>satislar-z11-stres</code> konusuna üretim yapıldı, ardından Spark Streaming (2 dk watermark) çalıştırıldı.</li>
  <li><strong>Ne gördük ve neye bakınca gördük?</strong> Üretici <strong>12.000</strong> olayı (tekrarlarla <strong>12.033</strong> saklanan Kafka mesajı; 22 kirli → 11.978 geçerli tekil) <strong>15,49 saniyede</strong> (efektif <strong>774,9 olay/s</strong>) başarıyla Kafka'ya bastı. Buna karşın Spark loglarında <code>WARN ProcessingTimeExecutor: Current batch is falling behind. The trigger interval is 3000 milliseconds, but spent 20765 milliseconds</code> uyarısı oluştu; 90 s ölçüm sonunda yalnızca <strong>6.851</strong> mesaj tüketilebildi, <strong>5.182 mesaj ise Kafka'da işlenmeden kuyrukta (consumer lag) kaldı</strong>. İşlenen 6.851 mesajın <strong>2.942'si (~%42,9)</strong> 2 dk watermark tarafından atıldı (okunabilir kopya: <code>kanit/kirilma-deneyi-stres-okunabilir.txt</code>).</li>
  <li><strong>Gerçek sistemde yanıt:</strong> Spark executor sayısı Kafka bölüm sayısına (≥6) eşitlenir; yüksek geç veri oranlarında kısa watermark tek başına yeterli olmadığından ham arşiv (<code>--ham-arsiv</code>) üzerinden saatlik/günlük Delta uzlaştırma işi zorunlu tutulur.</li>
</ul>

<!-- 12. YAPAY ZEKÂ KULLANIM BEYANI (Z12) -->
<h1>12. Yapay Zekâ Kullanım Beyanı (Z12)</h1>
<p>BSM 461 Yapay Zekâ Politikası (Bölüm 10) uyarınca projede kullanılan yapay zekâ araçları, kapsamları ve doğrulama sınırları Tablo 11'de açıkça beyan edilmiştir:</p>
<p class="tbl-cap">Tablo 11. Z12 Yapay Zekâ Kullanım Beyanı.</p>
<table>
  <colgroup><col style="width:18%"><col style="width:24%"><col style="width:58%"></colgroup>
  <thead><tr><th>Araç</th><th>Kullanıldığı Adımlar</th><th>Kullanım Kapsamı ve Sınırı</th></tr></thead>
  <tbody>
  <tr><td><strong>ChatGPT / Codex (OpenAI)</strong></td><td>Adım 3–10 (Z0 taslak, Z1, Z2, Z4, Z5, Z7)</td><td>Veri sözlüğü taslağı, Parquet/DuckDB/Spark deney betiklerinin yazımı, Spark <code>BlockManager</code> hata teşhisi ve Delta kesinti betiklerinin hazırlanması. Tüm deneyler yerel Docker ortamında çalıştırılarak gerçek çıktılarla doğrulanmıştır.</td></tr>
  <tr><td><strong>Claude (Anthropic)</strong></td><td>Kod inceleme ve mimari değerlendirme</td><td>Z0–Z12 eksiklik denetimi, <code>is/akis_iskelet.py</code> içindeki <code>_id</code> üzerine yazma ve <code>dropDuplicates</code> mantık hatalarının tespiti.</td></tr>
  <tr><td><strong>Gemini / Antigravity</strong></td><td>Z6, Z8, Z9, Z10, Z11 düzeltme, otomatik test yürütme, rapor/sunum üretimi</td><td><code>is/akis_iskelet.py</code> ve <code>analiz/servis_ve_pano.py</code> hata düzeltmeleri, Docker imaj bağımlılıkları (<code>pymongo</code>, <code>matplotlib</code>), Z8 watermark/restart, Z10 veri kalitesi/grafik ve Z11 kırılma testlerinin Docker ortamında otomatik yürütülmesi ve bu rapor/sunum taslaklarının ölçülmüş gerçek kanıtlardan derlenmesi.</td></tr>
  </tbody>
</table>
<p><strong>Sorumluluk ve Doğrulama Notu:</strong> Rapordaki hiçbir sayı uydurulmamıştır; tüm metrikler <code>kanit/</code> altındaki ham günlük ve CSV dosyalarından alınmıştır. Otomatik olarak yürütülen testler ve üretilen rapor/sunum taslakları grup üyeleri tarafından gözden geçirilip onaylanmadan teslim edilmeyecektir; sunumda tüm mimari kararların savunulması grup üyelerinin sorumluluğundadır.</p>

<!-- 13. KATKI BEYANI -->
<h1>13. Katkı Beyanı</h1>
<p class="tbl-cap">Tablo 12. Grup üyeleri katkı beyanı ve onay tablosu.</p>
<table>
  <colgroup><col style="width:18%"><col style="width:15%"><col style="width:49%"><col style="width:18%"></colgroup>
  <thead><tr><th>Üye / Ad Soyad</th><th>Öğrenci No</th><th>Gerçekleştirilen Katkılar</th><th>Onay Durumu</th></tr></thead>
  <tbody>
  <tr><td><strong>Khalid Almuanen</strong></td><td><code>G211210575</code></td><td>Ortam kurulumu, Z1 ilk ölçek hesabı, Z2 JSON/Parquet/kodek deneyleri, Z4 küçük dosya birleştirme, Z5 Batch analizleri ve AQE/Broadcast optimizasyonu, Z7 Delta Time Travel ve atomik kesinti deneyleri, Z0/Z11 ortak çalışma.</td><td><strong>Onaylandı</strong></td></tr>
  <tr><td><strong>Fatmagül Kurt</strong></td><td><code>G231210048</code></td><td>Z3 çarpıklık ve tekrar ölçümü, Z6 MongoDB servis deposu ve p99 ölçümü, Z8 Spark Structured Streaming hattı geliştirme, Z9 pano görselleştirmesi, Z0/Z11 ortak çalışma.</td><td><strong>Onaylandı</strong></td></tr>
  <tr><td><strong>Polad Hatamov</strong></td><td><code>B231210559</code></td><td>Z10 veri kalitesi, KVKK değerlendirmesi ve Batch bulgu grafikleri, rapor bölümlerinin bütünleştirilmesi ve son kontrol, Z0/Z11 ortak çalışma.</td><td><strong>Onaylandı</strong></td></tr>
  </tbody>
</table>

<h2>Kaynakça</h2>
<ol>
  <li>Kaynak, S. (2026). <em>BSM 461 Büyük Veriye Giriş — Dönem Projesi Ödev Yönergesi (2026–2027 Güz)</em>. Sakarya Üniversitesi.</li>
  <li>Kaynak, S. (2026). <em>BSM 461 Dönem Projesi Başlangıç Kiti</em>. https://github.com/sumeyyekaynak/bsm461-proje-kit</li>
  <li>Apache Spark 3.5.3 Documentation — Structured Streaming &amp; Adaptive Query Execution. https://spark.apache.org/docs/3.5.3/</li>
  <li>Delta Lake 3.2 Documentation — Transaction Log &amp; Time Travel. https://docs.delta.io/</li>
  <li>Apache Kafka 4.0 Documentation — KRaft &amp; Idempotent Producer. https://kafka.apache.org/documentation/</li>
  <li>MongoDB 7.0 Manual — Indexes, Explain Results &amp; Sharding. https://www.mongodb.com/docs/v7.0/</li>
</ol>

<!-- EKLER -->
<h1 class="pb">Ekler</h1>
<h2>Ek A — Ortam Doğrulama Kanıtı (<code>kanit/ortam.png</code>)</h2>
<div class="fig">
  <img src="{img_ortam}" alt="Ortam Doğrulama">
  <div class="cap">Ek Şekil A.1. Başlangıç kiti çekirdek doğrulama çıktısı (Kafka, S3, DuckDB, Spark, Delta).</div>
</div>
<h2>Ek B — Z5 Fiziksel Plan Özeti (<code>kanit/explain-1.txt</code>)</h2>
<pre>{explain_excerpt}</pre>

<div class="keep-block">
<h2 class="pb">Ek C — Veri Sözlüğü ve Dört Kusur Örneği (<code>kanit/veri_sozlugu.md</code>)</h2>
<p>Adım 3 kapsamında incelenen Şablon 2 (<code>satis</code>) olay şeması (7 temel alan + 3 yardımcı/boyut dosyası: <code>satis_baslangic_stok.csv</code>, <code>urunler.csv</code>, <code>magazalar.csv</code>) Ek Tablo C.1'de, başlangıç kitinin ürettiği dört veri kusurunun <code>G211210575</code> verisindeki gerçek karşılıkları ise Ek Tablo C.2'de özetlenmiştir.</p>
<p class="tbl-cap">Ek Tablo C.1. Şablon 2 (<code>satis</code>) olay verisi sözlüğü — alanlar, tipler, açıklamalar ve gerçek örnek değerler.</p>
<table>
  <colgroup><col style="width:17%"><col style="width:13%"><col style="width:14%"><col style="width:30%"><col style="width:26%"></colgroup>
  <thead><tr><th>Alan</th><th>JSON Tipi</th><th>Spark Tipi</th><th>Açıklama</th><th>Örnek Değer</th></tr></thead>
  <tbody>
  <tr><td><code>olay_zamani</code></td><td>String</td><td>Timestamp</td><td>ISO-8601 UTC olay zaman damgası</td><td><code>2026-11-24T10:09:46.654Z</code></td></tr>
  <tr><td><code>siparis_id</code></td><td>String</td><td>String</td><td>Sipariş/işlem kimliği (çalıştırma içi sayaç)</td><td><code>S000000063</code></td></tr>
  <tr><td><code>magaza_id</code></td><td>Integer</td><td>Int / Long</td><td>Mağaza kimliği (1–20 arası)</td><td><code>11</code></td></tr>
  <tr><td><code>urun_id</code></td><td>Integer</td><td>Int / Long</td><td>Ürün kimliği (1–500 arası, Zipf dağılımlı)</td><td><code>56</code></td></tr>
  <tr><td><code>adet</code></td><td>Integer</td><td>Int / Long</td><td>İşlem adedi (satış/iade 1–5; stok girişi 20–200)</td><td><code>5</code></td></tr>
  <tr><td><code>birim_fiyat</code></td><td>Number</td><td>Double</td><td>Ürünün birim satış fiyatı (TL)</td><td><code>28.85</code></td></tr>
  <tr><td><code>tur</code></td><td>String</td><td>String</td><td>Olay türü (<code>satis</code>, <code>iade</code>, <code>stok_girisi</code>)</td><td><code>iade</code></td></tr>
  </tbody>
</table>
</div>

<div class="keep-block">
<p class="tbl-cap">Ek Tablo C.2. Başlangıç kitinin bilerek eklediği dört veri kusuru ve G211210575 verisindeki kanıtları.</p>
<table>
  <colgroup><col style="width:20%"><col style="width:45%"><col style="width:35%"></colgroup>
  <thead><tr><th>Kusur Türü</th><th>G211210575 Verisinden Gerçek Örnek / Ölçüm</th><th>Kanıt Dosyası ve Politika</th></tr></thead>
  <tbody>
  <tr><td><strong>1. Çarpık anahtar</strong></td><td><code>urun_id=1</code> (kozmetik) 14 günde tek başına <strong>1.400.292 adet</strong> (%17,34); Spark hash simülasyonunda (gerçek Kafka ölçümü değil) 6 bölümde 1,69×, <code>magaza_id=10</code> (%10,74) 8 bölümde 1,71× çarpıklık</td><td><code>kanit/z5_batch1_top10.csv</code>, <code>kanit/z5_skew_olcumleri.csv</code> (Z3/Z5 AQE + Broadcast + tuzlama)</td></tr>
  <tr><td><strong>2. Geç olay</strong></td><td><code>--hiz 50 --sure 30</code> akışında %15 geç veriyle (≤30 dk) 2 dk watermark altında <strong>134 olay (%8,95)</strong>, %30 geç veriyle <strong>243 olay (%16,22)</strong> geç kalıp atıldı</td><td><code>kanit/z8_watermark_deney.txt</code>, <code>kanit/z8_uzlastirma_sonuc.csv</code> (Z8 hız katmanı + arşiv uzlaştırma)</td></tr>
  <tr><td><strong>3. Tekrar eden olay</strong></td><td>3.000.000 ham JSONL satırında <strong>5.944 birebir tekrar</strong> (%0,1981); Z8 akışında 1.500 bildirilen olaya karşın <strong>1.507</strong> Kafka mesajı (+7 tekrar)</td><td><code>kanit/z10_veri_kalitesi.csv</code>, <code>kanit/z8_watermark_deney.txt</code> (<code>dropDuplicates</code> + <code>ReplaceOne</code>)</td></tr>
  <tr><td><strong>4. Kirli kayıt</strong></td><td>3.000.000 ham kayıtta <strong>5.997 kirli kayıt</strong> (3.000 eksik anahtar + 2.997 <code>null</code>; örn. <code>tur</code>: 537 eksik / 518 null, <code>adet</code>: 479 eksik / 536 null)</td><td><code>kanit/z10_veri_kalitesi.csv</code> (ham kova korunur; sorguda <code>isNotNull</code>, <code>adet&gt;0</code>, <code>birim_fiyat&gt;0</code> ile elenir)</td></tr>
  </tbody>
</table>
<p style="color:#475569;"><strong>Örnek geçerli olay (<code>kanit/adim3_ornek100.jsonl</code>, satır 1):</strong> <code>{{"olay_zamani": "2026-11-21T16:59:52.368Z", "siparis_id": "S000000007", "magaza_id": 18, "urun_id": 11, "adet": 5, "birim_fiyat": 448.42, "tur": "satis"}}</code></p>
</div>

<!-- SON SAYFA: KATKI BEYANI VE GRUP ONAY SAYFASI (Bölüm 5 gereği raporun son sayfası) -->
<div class="pb">
  <h1>Katkı Beyanı ve Grup Onay Sayfası (Raporun Son Sayfası)</h1>
  <p>Bu sayfa, BSM 461 Dönem Projesi Ödev Yönergesi Bölüm 5 (<em>"Katkı beyanı — Raporun son sayfası: Her üyenin yaptığı işler, üç üyenin adı ve onayıyla"</em>) gereğince Bölüm 13'teki katkı beyanının nihai onay kopyası olarak raporun son sayfasına eklenmiştir.</p>
  <table>
    <tr><th style="width:28%;">Ders / Dönem</th><td>BSM 461 — Büyük Veriye Giriş · 2026–2027 Güz Dönemi</td></tr>
    <tr><th>Şube / Grup Kodu</th><td>2. Öğretim A (<strong>2A</strong>) · <strong>G211210575</strong></td></tr>
    <tr><th>Proje Şablonu</th><td>Şablon 2 — Gerçek Zamanlı Satış ve Stok Takibi (<code>--sablon satis</code>)</td></tr>
    <tr><th>Teslim Commit Kimliği</th><td>{TESLIM_COMMIT_HTML}</td></tr>
  </table>
  <p class="tbl-cap">Son Sayfa Onay Tablosu. Grup üyelerinin bireysel katkıları ve grup onayı.</p>
{FINAL_APPROVAL_TABLE_HTML}
</div>
</body>
</html>
"""

SLIDES_HTML = f"""<!DOCTYPE html>
<html lang="tr">
<head>
<meta charset="utf-8">
<title>BSM 461 Sunum — G211210575 (2A)</title>
<style>
  @page {{ size: 297mm 167mm; margin: 0; }}
  * {{ box-sizing: border-box; }}
  body {{ margin: 0; font-family: 'Segoe UI', Arial, sans-serif; color: #0f172a; background: #fff; }}
  .slide {{ width: 297mm; height: 167mm; padding: 12mm 14mm 10mm 14mm; page-break-after: always; position: relative; display: flex; flex-direction: column; }}
  .slide:last-child {{ page-break-after: auto; }}
  .hdr {{ border-bottom: 2.5px solid #1e3a8a; padding-bottom: 5px; margin-bottom: 10px; }}
  .hdr h1 {{ font-size: 17pt; margin: 0; color: #1e3a8a; }}
  .ftr {{ position: absolute; bottom: 5mm; left: 14mm; right: 14mm; display: flex; justify-content: space-between; font-size: 8.5pt; color: #64748b; border-top: 1px solid #e2e8f0; padding-top: 3px; }}
  .grid2 {{ display: grid; grid-template-columns: 1fr 1fr; gap: 14px; flex: 1; align-items: start; }}
  .card {{ background: #f8fafc; border: 1px solid #cbd5e1; border-radius: 8px; padding: 10px 12px; }}
  .card h2 {{ font-size: 13pt; margin: 0 0 6px 0; color: #1e3a8a; }}
  ul {{ margin: 4px 0 4px 18px; padding: 0; font-size: 11pt; line-height: 1.4; }}
  li {{ margin-bottom: 4px; }}
  table {{ width: 100%; border-collapse: collapse; font-size: 10pt; margin-top: 4px; }}
  th, td {{ border: 1px solid #cbd5e1; padding: 5px 7px; text-align: left; }}
  th {{ background: #eff6ff; color: #0f172a; }}
  .num {{ text-align: right; }}
  .kpi-row {{ display: grid; grid-template-columns: repeat(4, 1fr); gap: 10px; margin-bottom: 10px; }}
  .kpi {{ background: #1e3a8a; color: #fff; border-radius: 8px; padding: 8px 10px; text-align: center; }}
  .kpi .v {{ font-size: 16pt; font-weight: 700; }}
  .kpi .l {{ font-size: 8.5pt; color: #dbeafe; }}
  img.fit {{ width: 100%; max-height: 102mm; object-fit: contain; border: 1px solid #cbd5e1; border-radius: 6px; }}
</style>
</head>
<body>

<!-- SLIDE 1: Doldurulmuş Omurga Şeması (ZORUNLU İLK SLAYT, 0-2 dk) -->
<div class="slide">
  <div class="hdr">
    <h1>BSM 461 — Gerçek Zamanlı Satış ve Stok Takibi (Mimari Omurga · Z0)</h1>
  </div>
  <div style="flex:1;display:flex;flex-direction:column;justify-content:center;">
    {ARCH_SVG_SLIDE}
    <div style="display:grid;grid-template-columns:1.35fr 1fr 0.85fr;gap:10px;margin-top:8px;font-size:9.5pt;">
      <div class="card"><strong>Grup Üyeleri:</strong> G211210575 Khalid Almuanen · G231210048 Fatmagül Kurt · B231210559 Polad Hatamov</div>
      <div class="card"><strong>Senaryo:</strong> 200 olay/s (4× tepe=800), ≤120 s uyarı, %15 geç (30 dk), 0 kayıp</div>
      <div class="card"><strong>Saklama &amp; Servis:</strong> 1.095 gün · MongoDB p99 ≤ 200 ms</div>
    </div>
  </div>
  <div class="ftr"><span>Sakarya Üniversitesi · Bilgisayar Mühendisliği · BSM 461</span><span>Slayt 1 / 9</span></div>
</div>

<!-- SLIDE 2: Analiz Soruları ve Ölçek (Z1, Z2, Z4) -->
<div class="slide">
  <div class="hdr">
    <h1>Analiz Soruları, Ölçek ve Depolama Kararları (Z1 · Z2 · Z4)</h1>
  </div>
  <div class="kpi-row">
    <div class="kpi"><div class="v">2,895 TB</div><div class="l">1.095 Gün Ham JSON</div></div>
    <div class="kpi"><div class="v">0,204 TB</div><div class="l">Parquet ZSTD (-%92,95)</div></div>
    <div class="kpi"><div class="v">9,9×</div><div class="l">Parquet ZSTD Sorgu Hızı</div></div>
    <div class="kpi"><div class="v">1,82×</div><div class="l">98 → 14 Dosya Hızlanma</div></div>
  </div>
  <div class="grid2">
    <div class="card">
      <h2>4 Analiz Sorusu</h2>
      <ul>
        <li><strong>B1 (Toplu):</strong> Son 14 günde en çok satılan ürünler ve kategoriler.</li>
        <li><strong>B2 (Toplu):</strong> Mağazalara göre iade oranları.</li>
        <li><strong>S1 (Akış):</strong> Kritik stok (&lt;20) altındaki mağaza-ürünler.</li>
        <li><strong>S2 (Akış):</strong> Mağaza bazında son 1 saatlik net ciro.</li>
      </ul>
    </div>
    <div class="card">
      <h2>Z2 Kodek &amp; Z4 Birleştirme Ölçümleri (2.994.056 Kayıt)</h2>
      <table>
        <tr><th>Biçim / Durum</th><th class="num">Boyut</th><th class="num">Okuma Ort.</th></tr>
        <tr><td>JSONL (ham)</td><td class="num">399,31 MiB</td><td class="num">3,10 s</td></tr>
        <tr><td>Parquet Snappy</td><td class="num">49,24 MiB</td><td class="num">0,53 s</td></tr>
        <tr><td><strong>Parquet ZSTD (Seçilen)</strong></td><td class="num"><strong>28,16 MiB</strong></td><td class="num"><strong>0,31–0,34 s</strong></td></tr>
        <tr><td>Z4: 98 dosya → 14 dosya</td><td class="num">49,63 → 48,70 MiB</td><td class="num">1,364 → 0,750 s</td></tr>
      </table>
    </div>
  </div>
  <div class="ftr"><span>G211210575 · 2A</span><span>Slayt 2 / 9</span></div>
</div>

<!-- SLIDE 3: En Önemli Karar 1 — Batch Optimizasyonu ve Delta Lake (Z5, Z7) -->
<div class="slide">
  <div class="hdr">
    <h1>Karar 1: Spark Batch Optimizasyonu (Z5) ve Delta Lake (Z7)</h1>
  </div>
  <div class="grid2">
    <div>
      <img class="fit" src="{img_spark_stages}" alt="Spark UI">
      <p style="font-size:9.5pt;color:#475569;margin:4px 0 0 0;">Spark UI: 15,3 MiB / 2,99M kayıt → BroadcastHashJoin + Combiner ile yalnızca 6,2 KiB shuffle.</p>
    </div>
    <div style="display:flex;flex-direction:column;gap:8px;">
      <div class="card">
        <h2>Z5: Ölçümlü Performans (3 Tekrar Ort.)</h2>
        <table>
          <tr><th>Strateji</th><th class="num">Ort. (s)</th><th class="num">Hızlanma</th></tr>
          <tr><td>SortMerge (<code>shuffle=20</code>)</td><td class="num">18,754</td><td class="num">1,00×</td></tr>
          <tr><td>AUTO + AQE (<code>shuffle=8</code>)</td><td class="num">9,319</td><td class="num">2,01×</td></tr>
          <tr><td><strong>AUTO + AQE (<code>shuffle=20</code>)</strong></td><td class="num"><strong>7,698</strong></td><td class="num"><strong>2,44×</strong></td></tr>
        </table>
      </div>
      <div class="card">
        <h2>Z7: Atomik Kesinti (<code>docker kill</code>, ExitCode 137)</h2>
        <ul>
          <li><strong>Time Travel:</strong> v0 (2,64M) → v1 (2,81M) doğrulandı.</li>
          <li><strong>Delta Lake:</strong> Kesintide v0 (180.372 kayıt) %100 korundu.</li>
          <li><strong>Düz Parquet:</strong> 0 dosya kaldı, <code>UNABLE_TO_INFER_SCHEMA</code> ile çöktü.</li>
        </ul>
      </div>
    </div>
  </div>
  <div class="ftr"><span>G211210575 · 2A</span><span>Slayt 3 / 9</span></div>
</div>

<!-- SLIDE 4: En Önemli Karar 2 — Akış, Watermark ve 0 Kayıp Uzlaştırma (Z3, Z8) -->
<div class="slide">
  <div class="hdr">
    <h1>Karar 2: Akış Hattı, Watermark ve Arşiv Uzlaştırması (Z3 · Z8)</h1>
  </div>
  <div class="grid2">
    <div class="card">
      <h2>Çelişen Senaryo Koşulları &amp; Çözüm</h2>
      <ul>
        <li><strong>Çelişki:</strong> 30 dk geç gelen olay için 120 s'de uyarı vermek fiziksel olarak imkânsızdır.</li>
        <li><strong>Hız Katmanı:</strong> 30 s trigger + <code>update</code> modu → varıştan ~30–60 s tasarım hedefi (uçtan uca uyarı gecikmesi ölçülmedi).</li>
        <li><strong>Temizlenmiş Arşiv:</strong> <code>--ham-arsiv</code> geçerli olayları watermark düşürmesi olmadan S3'te saklar (kirli kayıtlar hariç).</li>
        <li><strong>İdempotentlik:</strong> <code>olay_zamani</code> + iş alanları ile dedup + MongoDB <code>ReplaceOne</code>.</li>
        <li><strong>Z3 Bölümleme &amp; Tuzlama:</strong> <code>acks=all</code>; Spark hash simülasyonunda (gerçek Kafka ölçümü değil) 6p <code>urun_id</code> 1,69×, 8p <code>magaza_id</code> 1,71×; 8 bölümde <code>urun_id</code> <strong>2,65× → bileşik 1,48× / tuzlama 1,16×</strong> (-%56,0; toplam/ciro sabit).</li>
      </ul>
    </div>
    <div class="card">
      <h2>Z8 Watermark, Uzlaştırma &amp; S3 Restart</h2>
      <table>
        <tr><th>Deney (1.507 Kafka)</th><th class="num">WM Atılan</th><th class="num">Kapalı Pencere Farkı</th></tr>
        <tr><td>%15 geç · WM=2 dk</td><td class="num">134 (%8,95)</td><td class="num">+117 işlem · +306.011 TL</td></tr>
        <tr><td>%30 geç · WM=2 dk</td><td class="num">243 (%16,22)</td><td class="num">+238 işlem · +675.784 TL</td></tr>
        <tr><td>%15 geç · WM=30 dk</td><td class="num">0 (%0,00)</td><td class="num">— (arşiv koşulmadı; 1.498/1.498 doğrudan)</td></tr>
      </table>
      <p style="font-size:10pt;margin-top:8px;"><strong>S3 Restart Deneyi:</strong> Parti 1 (100+1) → Durdur → Parti 2 (100) → Aynı checkpoint ile devam = <strong>201/201 tekil işlem</strong> (20.010 TL, <strong>0 kayıp, 0 çift sayım</strong>).</p>
    </div>
  </div>
  <div class="ftr"><span>G211210575 · 2A</span><span>Slayt 4 / 9</span></div>
</div>

<!-- SLIDE 5: Çalışan Sistem — MongoDB Z6 & Pano Z9 (5-7 dk) -->
<div class="slide">
  <div class="hdr">
    <h1>Çalışan Sistem: MongoDB Servis Deposu (Z6) ve Pano (Z9)</h1>
  </div>
  <div class="kpi-row">
    <div class="kpi"><div class="v">1.883</div><div class="l">stok_durumu (20 Mağaza)</div></div>
    <div class="kpi"><div class="v">IXSCAN</div><div class="l">Doğrulanan İndeks Planı</div></div>
    <div class="kpi"><div class="v">2,23 ms</div><div class="l">MongoDB p50 (1000 sorgu)</div></div>
    <div class="kpi"><div class="v">7,55 ms</div><div class="l">MongoDB p99 (≤ 200 ms)</div></div>
  </div>
  <div style="text-align:center;flex:1;">
    <img class="fit" style="max-height:92mm;" src="{img_z9_pano}" alt="Z9 Pano">
  </div>
  <div class="ftr"><span>Bileşik anahtar _id=magaza_id_urun_id ile 20 mağaza bağımsız saklanır</span><span>Slayt 5 / 9</span></div>
</div>

<!-- SLIDE 6: Nerede Kırılır? — Z11 Gerçek Deneyler (7-9 dk) -->
<div class="slide">
  <div class="hdr">
    <h1>Bu Sistem Nerede Kırılır? — Z11 Gerçek Kırılma Deneyleri</h1>
  </div>
  <div class="grid2">
    <div class="card">
      <h2>Deney 1: Tek Kafka Broker Kesintisi</h2>
      <ul>
        <li><strong>Tetik:</strong> <code>docker compose stop kafka</code> (<code>RF=1</code>).</li>
        <li><strong>Belirti:</strong> <strong>10/10 mesaj</strong> 5,00 s'de gönderilemedi (<code>_MSG_TIMED_OUT</code> + DNS hatası).</li>
        <li><strong>Kurtarma:</strong> <code>start</code> yalnızca <strong>hizmet kurtarma (~2 s)</strong> sağladı; onaylı 10+10=20 mesaj saklandı, başarısız 10 denemenin yeniden iletimi kanıtlanmadı.</li>
        <li><strong>Çözüm:</strong> ≥3 broker, <code>RF=3</code>, <code>min.insync.replicas=2</code>.</li>
      </ul>
    </div>
    <div class="card">
      <h2>Deney 2: 4× Tepe Yük (800/s) + %50 Geç Veri</h2>
      <ul>
        <li><strong>Kafka:</strong> 12.000 olayı 15,49 s'de (<strong>774,9 olay/s</strong>) taşıdı.</li>
        <li><strong>Spark Kırılması:</strong> <code>Current batch is falling behind</code> (<strong>20,765 s</strong>); 90 s'de <strong>6.851</strong> işlendi, <strong>5.182</strong> mesaj kuyrukta (lag) kaldı.</li>
        <li><strong>Geç Veri Kaybı:</strong> İşlenen 6.851 olayın <strong>2.942'si (~%42,9)</strong> 2 dk WM'de atıldı.</li>
        <li><strong>Çözüm:</strong> ≥6 executor çekirdeği + ham arşiv uzlaştırması.</li>
      </ul>
    </div>
  </div>
  <div class="ftr"><span>Kanıtlar: kanit/kirilma-deneyi-kafka.log · kanit/kirilma-deneyi-stres.log · Z7 Delta vs Parquet</span><span>Slayt 6 / 9</span></div>
</div>

<!-- SLIDE 7: Analizden Bulgular — Z10 Grafik 1 (9-10 dk) -->
<div class="slide">
  <div class="hdr">
    <h1>Analiz Bulgusu 1: En Çok Satılan Ürünler ve Kategoriler (Z10)</h1>
  </div>
  <div style="text-align:center;flex:1;">
    <img class="fit" style="max-height:105mm;" src="{img_z10_b1}" alt="Batch 1">
    <p style="font-size:11.5pt;font-weight:600;color:#1e3a8a;margin-top:8px;">Bulgu: 14 günde 8.075.059 satışın %33,8'i kozmetik kategorisinden (2,73M) ve tek başına %17,3'ü Ürün 1'den (1,40M) gelmiştir (Zipf çarpıklığı).</p>
  </div>
  <div class="ftr"><span>Veri kalitesi (3M ham kayıt): 5.944 tekrar (%0,20) ve 5.997 kirli kayıt (%0,20; 11 kayıt kesişir → 2.988.070 temiz tekil)</span><span>Slayt 7 / 9</span></div>
</div>

<!-- SLIDE 8: Analizden Bulgular — Z10 Grafik 2 -->
<div class="slide">
  <div class="hdr">
    <h1>Analiz Bulgusu 2: Mağazalara Göre İade Oranları (Z10)</h1>
  </div>
  <div style="text-align:center;flex:1;">
    <img class="fit" style="max-height:105mm;" src="{img_z10_b2}" alt="Batch 2">
    <p style="font-size:11.5pt;font-weight:600;color:#1e3a8a;margin-top:8px;">Bulgu: 20 mağazada ağırlıklı ortalama iade oranı %4,450 olup, M15 (Konya, %4,603) ile M2 (Sakarya, %4,325) arasında yalnızca 0,278 puan fark vardır.</p>
  </div>
  <div class="ftr"><span>KVKK: Doğrudan kişisel veri yok; siparis_id dolaylı tanımlayıcı riski nedeniyle yalnızca toplu sonuç paylaşılır</span><span>Slayt 8 / 9</span></div>
</div>

<!-- SLIDE 9: Özet ve Sorular (10-12 dk) -->
<div class="slide">
  <div class="hdr">
    <h1>Özet, Üretim Yol Haritası ve Sorular</h1>
  </div>
  <div class="grid2">
    <div class="card">
      <h2>Doğrulanan Temel Kazanımlar</h2>
      <ul>
        <li><strong>Depolama:</strong> Parquet ZSTD (-%92,95 boyut, 9,9× hız) + Z4 birleştirme (1,82×).</li>
        <li><strong>Toplu Hat:</strong> AQE + BroadcastHashJoin (7,698 s; 2,44× hız) + Delta atomikliği.</li>
        <li><strong>Akış &amp; Servis:</strong> 6 bölümlü Kafka, temiz arşiv uzlaştırması, S3 restart 201/201, MongoDB <strong>p99 = 7,55 ms</strong>.</li>
        <li><strong>Kırılma:</strong> 3 gerçek kesinti/stres deneyi ile sınırlar ölçüldü.</li>
      </ul>
    </div>
    <div class="card">
      <h2>Üretim Ortamına Geçiş Adımları</h2>
      <ul>
        <li>Kafka: 3+ broker, <code>RF=3</code>, <code>min.insync.replicas=2</code>, TLS/SASL.</li>
        <li>Spark: ≥6 çekirdekli dağıtık küme, dinamik kaynak tahsisi.</li>
        <li>Depolama: Çok düğümlü S3 + düzenli Delta <code>OPTIMIZE</code>/<code>VACUUM</code>.</li>
        <li>Servis: 3 düğümlü MongoDB Replica Set + hashed shard anahtarı.</li>
      </ul>
      <p style="margin-top:12px;font-weight:700;color:#1e3a8a;font-size:13pt;text-align:center;">Teşekkürler — Sorularınız?</p>
      <p style="margin-top:4px;font-size:9.5pt;color:#475569;text-align:center;">Sunum planı: 10 dk sunum + 2 dk soru-cevap</p>
    </div>
  </div>
  <div class="ftr"><span>GitHub: khalidAlmuanen/BSM461_Proje_2A_G211210575 · Grup G211210575 (2A)</span><span>Slayt 9 / 9</span></div>
</div>

</body>
</html>
"""

rep_html = CIKTI_DIR / "BSM461_Proje_2A_G211210575.html"
sun_html = CIKTI_DIR / "BSM461_Proje_2A_G211210575_sunum.html"
rep_html.write_text(REPORT_HTML, encoding="utf-8")
sun_html.write_text(SLIDES_HTML, encoding="utf-8")
print("HTML olusturuldu:", rep_html)
print("HTML olusturuldu:", sun_html)
