#!/usr/bin/env python3
"""
build_szenarien.py – schreibt data/szenarien.json (selten, nicht im Datenlauf)

Ausbaupfade der Fraunhofer-ISE-Studie „Wege zu einem klimaneutralen
Energiesystem“ (2024, Modell REMod), wie sie Energy-Charts zeigt: installierte
Leistung zur Stromerzeugung je Jahr 2025–2045 in vier Szenarien. Die Werte
ändern sich nur mit einer neuen Studie, daher ein Bauskript.

QUELLE
  Fraunhofer ISE, Studie „Wege zu einem klimaneutralen Energiesystem“ (2024),
  Daten über energy-charts.info (charts/remod_installed_power_2024)
  https://www.ise.fraunhofer.de/de/veroeffentlichungen/studien/wege-zu-einem-klimaneutralen-energiesystem.html

AUFRUF
  python scripts/tools/build_szenarien.py
"""
import json
import os
import urllib.request
from datetime import date

URL = "https://www.energy-charts.info/charts/remod_installed_power_2024/data/power_inst_all_{s}.json"
SZENARIEN = {"technology_open": "Technologieoffen", "efficiency": "Effizienz",
             "persistence": "Beharrung", "robust": "Robustheit"}
OUT = os.path.join(os.path.dirname(__file__), "..", "..", "data", "szenarien.json")
UA = {"User-Agent": "Mozilla/5.0 (compatible; EnergieDashboard/1.0)"}


def main():
    aus = {"stand": date.today().isoformat(),
           "quelle": "Fraunhofer ISE, Studie „Wege zu einem klimaneutralen Energiesystem“ (2024), Modell REMod, über Energy-Charts",
           "link": "https://www.ise.fraunhofer.de/de/veroeffentlichungen/studien/wege-zu-einem-klimaneutralen-energiesystem.html",
           "einheit": "GW", "jahre": None, "szenarien": {}}
    for key, name in SZENARIEN.items():
        with urllib.request.urlopen(urllib.request.Request(URL.format(s=key), headers=UA), timeout=60) as r:
            roh = r.read()
        try:
            d = json.loads(roh.decode("utf-8"))
        except UnicodeDecodeError:          # einzelne Dateien sind in Windows-1252 gespeichert
            d = json.loads(roh.decode("cp1252"))
        jahre = json.loads(d[0]["xAxisValues"]) if isinstance(d[0]["xAxisValues"], str) else d[0]["xAxisValues"]
        aus["jahre"] = aus["jahre"] or jahre
        reihen = {}
        for s in d:
            n = s["name"][0]["de"] if isinstance(s.get("name"), list) else s.get("name")
            daten = json.loads(s["data"]) if isinstance(s["data"], str) else s["data"]
            if any(v for v in daten):
                reihen[n] = [round(float(v), 2) for v in daten]
        aus["szenarien"][key] = {"name": name, "reihen": reihen}
        print(f"{name}: {', '.join(reihen)}")
    with open(OUT, "w", encoding="utf-8") as fh:
        json.dump(aus, fh, ensure_ascii=False, separators=(",", ":"))
    print(f"→ {OUT}: {os.path.getsize(OUT) // 1024} KB")


if __name__ == "__main__":
    main()
