#!/usr/bin/env python3
"""
build_kreise_struktur.py – schreibt data/kreise_struktur.json (selten, nicht im Datenlauf)

Energiebezogene Strukturdaten je Kreis für die Karte „Vor Ort“: wie geheizt wird,
wie alt und wie groß die Gebäude sind, wie viel gependelt und Auto gefahren wird
und wie viel Geld die Haushalte haben. Die Werte ändern sich höchstens einmal im
Jahr (Zensus: Stichtag 15.5.2022), die Rohdaten sind groß – daher ein Bauskript
wie für die Kartengeometrie.

QUELLEN
  Zensus 2022, Regionaltabelle Gebäude und Wohnungen (Statistische Ämter des
    Bundes und der Länder, Datenlizenz Deutschland – Namensnennung – 2.0)
  INKAR 2025 (BBSR Bonn, Datenlizenz Deutschland – Namensnennung – 2.0),
    Gebietsstand 31.12.2023

AUFRUF
  python scripts/tools/build_kreise_struktur.py [pfad/zu/inkar_2025.zip]
  Ohne Pfad wird die INKAR-ZIP geladen (gut 400 MB). Entpackt wird mit
  „unzip -p“, weil die Datei mit Deflate64 gepackt ist.
"""
import csv
import io
import json
import os
import subprocess
import sys
import urllib.request
from datetime import date

ZENSUS = "https://www.destatis.de/static/DE/zensus/gitterdaten/Regionaltabelle_Gebaeude_Wohnungen.xlsx"
INKAR = "https://www.bbr-server.de/imagemap/inkar/download/inkar_2025.zip"
OUT = os.path.join(os.path.dirname(__file__), "..", "..", "data", "kreise_struktur.json")
UA = {"User-Agent": "Mozilla/5.0 (compatible; EnergieDashboard/1.0)"}

# Zensus, Wohnungen in Gebäuden mit Wohnraum: Feld -> Spalten (Summe)
ZENSUS_WOHNUNGEN = {
    "wo":       ["ENERGIETRAEGER__%d" % i for i in range(1, 10)],   # Nenner: alle Wohnungen nach Energieträger
    "wo_gas":   ["ENERGIETRAEGER__1"],
    "wo_oel":   ["ENERGIETRAEGER__2"],
    "wo_holz":  ["ENERGIETRAEGER__3", "ENERGIETRAEGER__4"],
    "wo_wp":    ["ENERGIETRAEGER__5"],
    "wo_strom": ["ENERGIETRAEGER__6"],
    "wo_kohle": ["ENERGIETRAEGER__7"],
    "wo_fw":    ["ENERGIETRAEGER__8"],
    "wo_ofen":  ["HEIZTYP__5"],
    "wo_bj":    ["BAUJAHR_10JA__%02d" % i for i in range(1, 11)],   # Nenner fürs Baujahr
    "wo_alt":   ["BAUJAHR_10JA__%02d" % i for i in range(1, 6)],    # vor 1980 (vor der ersten Wärmeschutzverordnung)
    "wo_neu":   ["BAUJAHR_10JA__09", "BAUJAHR_10JA__10"],          # ab 2010
    "wo_eig":   ["NUTZUNG__01"],
    "wo_miet":  ["NUTZUNG__02"],
}
ZENSUS_QUOTEN = {"etq": "ETQ", "flaeche": "FLAECHE"}
ZENSUS_GEBAEUDE = {"geb": ["ZAHLWOHNGN_HHG__%d" % i for i in range(1, 6)], "geb_12": ["ZAHLWOHNGN_HHG__1", "ZAHLWOHNGN_HHG__2"]}

# INKAR: Feld -> Kürzel (jeweils der neueste Wert)
INKAR_FELDER = {
    "neu_ee":    "a_fert_wo_EE",         # % der fertiggestellten Wohnungen mit erneuerbarer Heizenergie
    "wofl":      "q_wofl_bev",           # Wohnfläche je Einwohner (m²)
    "pkw_dichte": "q_pkw_bev",           # Pkw je 1.000 Einwohner
    "pkw_diesel": "a_diesel",            # % Diesel am Pkw-Bestand
    "ausp":      "a_ausp_svw",           # % Auspendler an den Beschäftigten am Wohnort
    "oev_m":     "m_OEV20_DIST",         # Luftlinie zur nächsten Haltestelle (m, Mittel der Einwohner)
    "eink":      "d_Hausshaltseinkommen",  # Haushaltseinkommen je Einwohner (€ im Monat)
    "eink_nied": "a_hheink_niedrig",     # % Haushalte mit niedrigem Einkommen
    "wohngeld":  "a_HHwg",               # Wohngeldhaushalte je 1.000 Haushalte
}


def laden(url, ziel):
    with urllib.request.urlopen(urllib.request.Request(url, headers=UA), timeout=900) as r, open(ziel, "wb") as fh:
        while True:
            b = r.read(1 << 20)
            if not b:
                return ziel
            fh.write(b)


def zahl(x):
    if x is None:
        return None
    if isinstance(x, (int, float)):
        return float(x)
    s = str(x).strip().replace(".", "").replace(",", ".") if "," in str(x) else str(x).strip()
    try:
        return float(s)
    except ValueError:
        return None          # Sonderzeichen für Geheimhaltung o. ä.


def zensus_lesen(pfad):
    import openpyxl
    wb = openpyxl.load_workbook(pfad, read_only=True)
    out = {}

    def blatt(name, felder, quoten=None):
        rows = wb[name].iter_rows(values_only=True)
        kopf = [str(h or "").strip() for h in next(rows)]
        # Tippfehler in einer Kopfzelle der Quelle („NERGIETRAEGER__8“)
        kopf = ["E" + h if h.startswith("NERGIETRAEGER") else h for h in kopf]
        idx = {h: i for i, h in enumerate(kopf)}
        for r in rows:
            ags = str(r[idx["_RS"]] or "").strip()
            if len(ags) != 5 or not ags.isdigit():
                continue
            k = out.setdefault(ags, {"name": r[idx["Name"]]})
            for feld, spalten in felder.items():
                werte = [zahl(r[idx[s]]) for s in spalten]
                k[feld] = int(sum(w for w in werte if w is not None)) if any(w is not None for w in werte) else None
            for feld, sp in (quoten or {}).items():
                v = zahl(r[idx[sp]])
                k[feld] = round(v, 2) if v is not None else None

    blatt("CSV-Wohnungen", ZENSUS_WOHNUNGEN, ZENSUS_QUOTEN)
    blatt("CSV-Gebäude", ZENSUS_GEBAEUDE)
    return out


def inkar_lesen(zip_pfad):
    kuerzel = {v: f for f, v in INKAR_FELDER.items()}
    werte, jahre = {}, {}
    p = subprocess.Popen(["unzip", "-p", zip_pfad, "*.csv"], stdout=subprocess.PIPE)
    rd = csv.reader(io.TextIOWrapper(p.stdout, encoding="utf-8", errors="replace", newline=""), delimiter=";")
    kopf = next(rd)
    i = {n: kopf.index(n) for n in ("Kuerzel", "Raumbezug", "Kennziffer", "Zeitbezug", "Wert")}
    for r in rd:
        if len(r) < len(kopf) or r[i["Raumbezug"]] != "Kreise":
            continue
        feld = kuerzel.get(r[i["Kuerzel"]])
        if not feld or not r[i["Wert"]]:
            continue
        ags, jahr = r[i["Kennziffer"]].strip()[:5], r[i["Zeitbezug"]]
        alt = werte.setdefault(feld, {}).get(ags)
        if alt is None or jahr > alt[0]:
            werte[feld][ags] = (jahr, float(r[i["Wert"]].replace(",", ".")))
    p.wait()
    for feld, d in werte.items():
        jahre[feld] = max(j for j, _ in d.values())
    return werte, jahre


def main():
    tmp = os.environ.get("TMPDIR", "/tmp")
    zip_pfad = sys.argv[1] if len(sys.argv) > 1 else None
    if not zip_pfad:
        zip_pfad = os.path.join(tmp, "inkar_2025.zip")
        print("INKAR wird geladen (über 400 MB) …")
        laden(INKAR, zip_pfad)
    zx = os.path.join(tmp, "zensus_gw.xlsx")
    print("Zensus-Regionaltabelle wird geladen …")
    laden(ZENSUS, zx)
    kreise = zensus_lesen(zx)
    print(f"Zensus: {len(kreise)} Kreise")
    werte, jahre = inkar_lesen(zip_pfad)
    for feld, d in werte.items():
        print(f"INKAR {feld}: {len(d)} Kreise, Stand {jahre[feld]}")
        for ags, (_, v) in d.items():
            kreise.setdefault(ags, {})[feld] = round(v, 2)
    for k in kreise.values():
        k.pop("name", None)
    aus = {
        "stand": date.today().isoformat(),
        "quellen": {
            "zensus": "Zensus 2022, Statistische Ämter des Bundes und der Länder (Datenlizenz Deutschland – Namensnennung – 2.0), Stichtag 15.5.2022",
            "inkar": "INKAR 2025, BBSR Bonn (Datenlizenz Deutschland – Namensnennung – 2.0)",
        },
        "jahre": {**{f: "2022" for f in list(ZENSUS_WOHNUNGEN) + list(ZENSUS_QUOTEN) + list(ZENSUS_GEBAEUDE)}, **jahre},
        "kreise": dict(sorted(kreise.items())),
    }
    with open(OUT + ".tmp", "w", encoding="utf-8") as fh:
        json.dump(aus, fh, ensure_ascii=False, separators=(",", ":"))
    os.replace(OUT + ".tmp", OUT)
    print(f"→ {OUT}: {os.path.getsize(OUT) // 1024} KB")


if __name__ == "__main__":
    main()
