"""
Jahreskennzahlen je Land – dieselbe Rechnung wie für Deutschland (fetchers/kennzahlen.py), aus
Energy-Charts (öffentliche Nettoerzeugung und Day-Ahead-Preise der Gebotszone).

Je Land eine Datei data/laender/<iso>_jahre.json:
  years  Jahreswerte (Spotpreis, negative Stunden, Marktwerte, Erneuerbare, Last, Solar, Wind …)
  tage   Tagessummen je Jahr wie kennzahlen_tage.json – damit gehen „Jahr bis heute“ und Verlauf

Ein Land-Jahr braucht zwei große Abrufe. Je Lauf wird gerechnet, bis das Zeitbudget erreicht ist:
zuerst das laufende Jahr, wenn es älter als 20 Stunden ist, dann fehlende Vorjahre, das jüngste zuerst.
So sind nach einigen Läufen alle Länder ab 2015 vollständig.
"""
import json
import os
import time
from datetime import datetime, timezone
from typing import Dict, List, Optional

from core import paths, store
from fetchers import kennzahlen as K
from fetchers.laender import LAENDER, ORDNER

ERSTES_JAHR = 2015
BUDGET = int(os.environ.get('LAENDER_JAHRE_BUDGET', '420'))


def _zonen(iso: str, jahr: int) -> List[str]:
    bzn = LAENDER[iso][2]
    if not bzn:
        return []                                     # EU gesamt: keine einheitliche Gebotszone
    if iso == 'AT':                                   # bis Oktober 2018 gemeinsame Zone mit Deutschland
        return ['DE-AT-LU'] if jahr < 2018 else (['DE-AT-LU', 'AT'] if jahr == 2018 else ['AT'])
    return [bzn]


def _datei(iso: str) -> str:
    return os.path.join(ORDNER, iso.lower() + '_jahre.json')


def _lesen(iso: str) -> dict:
    try:
        with open(_datei(iso), encoding='utf-8') as fh:
            return (json.load(fh) or {}).get('data') or {}
    except Exception:
        return {}


def _schreiben(iso: str, d: dict) -> None:
    os.makedirs(ORDNER, exist_ok=True)
    pfad = _datei(iso)
    with open(pfad + '.tmp', 'w', encoding='utf-8') as fh:
        json.dump({'updated': store.now_iso(), 'stale': False, 'data': d,
                   'meta': {'source': 'Energy-Charts (Fraunhofer ISE), eigene Berechnung', 'land': iso}},
                  fh, ensure_ascii=False, separators=(',', ':'))
    os.replace(pfad + '.tmp', pfad)


def _offen(d: dict, jahr_jetzt: int) -> List[int]:
    """Fällige Jahre: laufendes Jahr (älter als 20 h), dann fehlende Vorjahre absteigend."""
    jahre = {y['year']: y for y in d.get('years') or []}
    tage = (d.get('tage') or {}).get('jahre') or {}
    out = []
    akt = jahre.get(jahr_jetzt)
    try:
        alt_h = (datetime.now(timezone.utc) - datetime.fromisoformat(akt['computed_at'])).total_seconds() / 3600 if akt else 1e9
    except Exception:
        alt_h = 1e9
    if alt_h > 20:
        out.append(jahr_jetzt)
    for j in range(jahr_jetzt - 1, ERSTES_JAHR - 1, -1):
        e = jahre.get(j)
        if e is None or e.get('partial') or str(j) not in tage:
            if not (e and e.get('_leer')):
                out.append(j)
    return out


def fetch() -> dict:
    t0 = time.time()
    jahr_jetzt = datetime.now(timezone.utc).year
    daten = {iso: _lesen(iso) for iso in LAENDER}
    # Reihenfolge: Länder mit den meisten offenen Jahren zuerst, damit alle zügig nutzbar werden
    auftraege = sorted(LAENDER, key=lambda i: (-len(_offen(daten[i], jahr_jetzt)), i))
    gerechnet, fehler, cap_cache = [], [], {}
    for iso in auftraege:
        land = LAENDER[iso][1]
        for jahr in _offen(daten[iso], jahr_jetzt):
            if time.time() - t0 > BUDGET:
                break
            try:
                if land not in cap_cache:
                    try:
                        cap_cache[land] = K._capacity(land)
                    except Exception:
                        cap_cache[land] = {}
                time.sleep(1.0)
                e = K._compute_year(jahr, cap_cache[land], country=land, zones=_zonen(iso, jahr))
            except Exception as ex:
                fehler.append(f'{iso} {jahr}: {type(ex).__name__}: {ex}'[:160])
                continue
            d = daten[iso]
            jahre = {y['year']: y for y in d.get('years') or []}
            if e is None:                                   # für dieses Jahr gibt es keine Daten
                jahre[jahr] = {'year': jahr, '_leer': True}
            else:
                tage = e.pop('_tage')
                jahre[jahr] = e
                T = d.setdefault('tage', {'felder': K.TAGE_FELDER, 'jahre': {}})
                T['felder'] = K.TAGE_FELDER
                T['jahre'][str(jahr)] = tage
            d['years'] = [jahre[j] for j in sorted(jahre)]
            d['land'], d['name'], d['stand'] = iso, LAENDER[iso][0], store.now_iso()
            _schreiben(iso, d)
            gerechnet.append(f'{iso} {jahr}')
        if time.time() - t0 > BUDGET:
            break
    offen = {iso: len(_offen(daten[iso], jahr_jetzt)) for iso in LAENDER}
    if not gerechnet and all(not (d.get('years')) for d in daten.values()):
        raise RuntimeError('Länder-Jahreskennzahlen: nichts berechnet; ' + '; '.join(fehler[:3]))
    return {'data': {'gerechnet': gerechnet, 'offen': offen, 'fehler': fehler},
            'meta': {'source': 'Energy-Charts (Fraunhofer ISE), eigene Berechnung'}}
