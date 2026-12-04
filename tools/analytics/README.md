# Energie Analytics: Neuberechnung der festen Daten

Die laufend aktualisierten Werte in `analytics.html` (Strommix, Börsenpreise, Gasspeicher, Sprit, Rohstoffe, Grenzflüsse)
kommen aus dem normalen Datenabruf des Dashboards und brauchen nichts von hier.

Diese Skripte rechnen die **festen Daten** neu, am besten einmal im Jahr oder wenn neue Jahreszahlen vorliegen:

- `data/analytics_basis.json` – Kreise, Gemeinden, EU-Länder, Netz, Kennzahlen für Analytics
- `grafiken/*.html` – die Seiten hinter „Alle Grafiken“
- `grafiken/katalog.json` und `grafiken/vorschau/*.jpg` – Liste und Vorschaubilder für „Alle Grafiken“
- `analytics.html` selbst

Alle Skripte im Ordner `tools/analytics` starten, Zwischenstände (`daten*.json`, `entwuerfe*.html`) landen ebenfalls hier
und werden nicht eingecheckt (siehe `.gitignore`). Python-Skripte mit `python3 -I` starten.
Benötigt: Python 3 mit `numpy`, `requests`, `openpyxl`, `Pillow`; Node mit Playwright (für Katalog und Vorschaubilder).

## 1. Rohdaten

Automatisch (landen in `roh/`):

| Skript | Inhalt |
|---|---|
| `hol_stunden.py` | Stundenwerte Strom und Preise seit 2015 (Energy-Charts) |
| `hol_mastr.py` | Windräder und große Anlagen aus dem Marktstammdatenregister |

Von Hand herunterladen nach `dl/`:

| Datei | Quelle |
|---|---|
| `dl/kwl.csv` | Kraftwerksliste der Bundesnetzagentur |
| `dl/h2/*.xlsx` | European Hydrogen Observatory |
| `dl/lau/lau2024.geojson` | Gemeindegrenzen, Eurostat GISCO (LAU 2024) |
| `dl/netz/*.csv` (`buses`, `lines`, `links`, `converters`, `transformers`) | Höchstspannungsnetz, PyPSA-Eur (OpenStreetMap) |
| `dl/wahl/wbz/btw25_wbz_ergebnisse.csv`, `dl/wahl/ew/Wbz_EW24_Ergebnisse.csv` | Bundeswahlleiterin |
| `dl/wahl/municipal_harm_25.csv`, `dl/wahl/state_harm_25.csv` | GERDA (German Election Database) |
| `inkar/kreise_alle.json` | INKAR (BBSR), Kreiskennzahlen |

Eurostat, Energy-Charts und Open-Meteo fragen die `prep`-Skripte direkt ab.

## 2. Daten rechnen (in dieser Reihenfolge)

```
prep.py, prep2.py … prep9.py, prep9b.py, prep9c.py, prep9d.py,
prep10.py, prep10b.py, prep10eu.py, prep11.py, prep11b.py, prep12.py, prep13.py, prep14.py
```

Jedes Skript schreibt `daten<N>.json`; die späteren lesen die früheren. `prep14.py` ergibt `daten14.json`, die Grundlage von Analytics.

`prep15.py` liest `data/netzkosten.json` und `data/mastr_gross.json` (beide vom laufenden Datenabruf) und schreibt
Schnappschüsse (`nk.json`, `nk_gem.json`, `gross.json`) für die Netzkosten-Grafiken (115–117) und die Gemeindekarte.
Die Seiten zeigen zuerst den Schnappschuss und laden danach die aktuellen Dateien aus `data/` nach – neue Daten
erscheinen also ohne Neubau; neu bauen muss man nur, damit auch der eingebettete Stand aktuell ist.

## 3. Grafikseiten bauen

```
bau1.py … bau8.py      # entwuerfe*.html
anker.py               # Sprungmarken #k<Nr> an jeder Grafik
node katalog.js        # Titel und Kernaussagen → katalog.json
```

## 4. Veröffentlichen

```
bau_grafiken.py        # grafiken/*.html und grafiken/katalog.json
node vorschau.js       # Bildschirmfotos jeder Grafik → vorschau_roh/
vorschau_klein.py      # → grafiken/vorschau/*.jpg
bau_dashboard.py       # analytics.html und data/analytics_basis.json
```

Welche Grafiken veröffentlicht werden und in welchem Thema sie stehen, steht oben in `bau_grafiken.py`
(`RAUS`, `THEMEN`, `AB`, `EINZELN`).

Jede Grafik bekommt beim Bauen eine Werkzeugleiste (Merken, Tabelle, Download als PNG/SVG/CSV, Teilen, Zitieren)
und eine Quellenangabe (`teil_werkzeug.js`). Herausgeber, Datensatz, Adresse und Lizenz jeder Quelle sowie die Zuordnung
Grafik → Quellen stehen in `quellen.py` (`QUELLEN`, `KARTEN`, `STAND`). Neue Grafik: Nummer in `KARTEN` eintragen.
Die Tabelle entsteht aus den Werten, die die Grafik beim Darüberfahren zeigt.
