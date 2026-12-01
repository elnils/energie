"""
Strom live: was heute und morgen ansteht – Energy-Charts (Fraunhofer ISE), Schnittstelle v2.

  /v2/signal                Stromampel: Anteil Erneuerbarer an der Last je Viertelstunde (heute)
                            mit Ampelstufe (0 rot, 1 gelb, 2 grün)
  /v2/price_next_day        Day-Ahead-Preise DE-LU für morgen (ab Mittag veröffentlicht)
  /v2/price                 Day-Ahead-Preise DE-LU heute (zum Vergleich)
  /v2/public_power_forecast Prognose Solar, Wind an Land, Wind auf See und Last (day-ahead), heute und morgen

Alles in Viertelstunden, Zeitstempel ISO mit Berliner Zeitzone. Kleine Abrufe (je < 30 KB).
Abgerufen wird nur, was neu sein kann: Preise für heute einmal am Tag, für morgen ab Mittag bis sie da
sind (Auktion gegen 12 Uhr, Veröffentlichung gegen 13 Uhr), Stromampel alle drei Stunden, Prognose alle
sechs Stunden. Alles andere wird aus der letzten Datei übernommen.
Lizenz CC BY 4.0, Quelle energy-charts.info (Preise: Bundesnetzagentur | SMARD.de).
"""
import json
import os
from datetime import datetime, timedelta
from typing import Dict, List, Optional
from zoneinfo import ZoneInfo

from core import http, paths, store

BERLIN = ZoneInfo('Europe/Berlin')
AMPEL_STD, PROGNOSE_STD = 3, 6       # Stunden, bis Ampel bzw. Prognose neu geladen werden

API = 'https://api.energy-charts.info/v2'
PROGNOSE = [('solar', 'solar'), ('wind_onshore', 'wind_an'), ('wind_offshore', 'wind_see'), ('load', 'last')]


def _get(path: str, params: Dict) -> dict:
    r = http.get_session().get(f'{API}/{path}', params=params, timeout=40)
    r.raise_for_status()
    return r.json()


def _reihe(d: dict, feld: str) -> Dict[str, list]:
    ts, v = [], []
    for p in d.get('data') or []:
        x = (p.get('values') or {}).get(feld)
        if p.get('timestamp'):
            ts.append(p['timestamp'][:16])
            v.append(None if x is None else round(float(x), 2))
    return {'ts': ts, 'v': v}


def _vorher() -> dict:
    try:
        with open(os.path.join(paths.DATA_DIR, 'strom_live.json'), encoding='utf-8') as fh:
            raw = json.load(fh)
        return raw.get('data') or {}
    except Exception:
        return {}


def _alter_std(iso: Optional[str], jetzt: datetime) -> float:
    try:
        return (jetzt - datetime.fromisoformat(iso)).total_seconds() / 3600
    except Exception:
        return 1e9


def fetch() -> dict:
    jetzt = datetime.now(BERLIN)
    heute, morgen = jetzt.date(), jetzt.date() + timedelta(days=1)
    alt = _vorher()
    geladen = dict(alt.get('geladen') or {})
    aus: Dict[str, object] = {}
    fehler: List[str] = []

    def uebernehmen(schluessel: str, gilt: bool) -> bool:
        if gilt and alt.get(schluessel):
            aus[schluessel] = alt[schluessel]
            return True
        return False

    # Ampel: alle drei Stunden (die Leiste gilt für heute)
    ampel_alt = (alt.get('ampel') or {}).get('ts') or ['']
    if not uebernehmen('ampel', ampel_alt[0][:10] == heute.isoformat() and _alter_std(geladen.get('ampel'), jetzt) < AMPEL_STD):
        try:
            d = _get('signal', {'country': 'de'})
            aus['ampel'] = {'ts': [p['timestamp'][:16] for p in d.get('data') or []],
                            'anteil': [(p.get('values') or {}).get('share') for p in d.get('data') or []],
                            'stufe': [(p.get('values') or {}).get('signal') for p in d.get('data') or []]}
            geladen['ampel'] = jetzt.isoformat(timespec='minutes')
        except Exception as e:
            fehler.append(f'signal: {e}'[:160])
            uebernehmen('ampel', ampel_alt[0][:10] == heute.isoformat())

    # Preise: heute einmal am Tag (gestern geladene Preise für morgen gelten heute), morgen ab Mittag bis vorhanden
    ph, pm = alt.get('preis_heute') or {}, alt.get('preis_morgen') or {}
    if ph.get('datum') == heute.isoformat():
        aus['preis_heute'] = ph
    elif pm.get('datum') == heute.isoformat():
        aus['preis_heute'] = pm
    abrufe = []
    if 'preis_heute' not in aus:
        abrufe.append(('preis_heute', 'price', {'bzn': 'DE-LU', 'start': heute.isoformat(), 'end': heute.isoformat()}))
    if pm.get('datum') == morgen.isoformat():
        aus['preis_morgen'] = pm
    elif jetzt.hour >= 12:
        abrufe.append(('preis_morgen', 'price_next_day', {'bzn': 'DE-LU'}))
    for schluessel, pfad, params in abrufe:
        try:
            d = _get(pfad, params)
            if pfad == 'price':                          # v2 /price: Feld day_ahead_price oder price
                feld = next(iter(((d.get('data') or [{}])[0].get('values') or {}).keys()), 'day_ahead_price')
            else:
                feld = 'day_ahead_price'
            r = _reihe(d, feld)
            if r['ts']:
                r['datum'] = r['ts'][0][:10]
                if schluessel == 'preis_morgen' and r['datum'] != morgen.isoformat():
                    continue                             # noch nicht veröffentlicht: alter Tag
                aus[schluessel] = r
        except Exception as e:
            fehler.append(f'{pfad}: {e}'[:160])

    # Prognose (day-ahead, heute und morgen): alle sechs Stunden
    prog_alt = alt.get('prognose') or {}
    prog_tag = ((prog_alt.get('last') or prog_alt.get('solar') or {}).get('ts') or [''])[0][:10]
    prognose = {}
    if prog_tag == heute.isoformat() and _alter_std(geladen.get('prognose'), jetzt) < PROGNOSE_STD:
        prognose, laden = prog_alt, []
    else:
        laden = PROGNOSE
    for typ, kurz in laden:
        try:
            d = _get('public_power_forecast', {'country': 'de', 'production_type': typ, 'forecast_type': 'day-ahead',
                                               'start': heute.isoformat(), 'end': morgen.isoformat()})
            r = _reihe(d, typ)
            if r['ts']:
                prognose[kurz] = r
        except Exception as e:
            fehler.append(f'forecast {typ}: {e}'[:160])
    if laden and prognose:
        geladen['prognose'] = jetzt.isoformat(timespec='minutes')
    elif laden and prog_tag == heute.isoformat():
        prognose = prog_alt                          # Abruf fehlgeschlagen: letzte Prognose von heute behalten
    if prognose:
        aus['prognose'] = prognose

    if not aus:
        raise RuntimeError('Energy-Charts live: nichts abrufbar; ' + '; '.join(fehler[:3]))
    aus['fehler'] = fehler
    aus['geladen'] = geladen
    aus['abgerufen'] = store.now_iso()
    return {'data': aus,
            'meta': {'source': 'Energy-Charts (Fraunhofer ISE), Schnittstelle v2; Preise: Bundesnetzagentur | SMARD.de',
                     'license': 'CC BY 4.0', 'url': 'https://energy-charts.info'}}
