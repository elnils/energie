"""
Strom live: was heute und morgen ansteht – Energy-Charts (Fraunhofer ISE), Schnittstelle v2.

  /v2/signal                Stromampel: Anteil Erneuerbarer an der Last je Viertelstunde (heute)
                            mit Ampelstufe (0 rot, 1 gelb, 2 grün)
  /v2/price_next_day        Day-Ahead-Preise DE-LU für morgen (ab Mittag veröffentlicht)
  /v2/price                 Day-Ahead-Preise DE-LU heute (zum Vergleich)
  /v2/public_power_forecast Prognose Solar, Wind an Land, Wind auf See und Last (day-ahead), heute und morgen

Alles in Viertelstunden, Zeitstempel ISO mit Berliner Zeitzone. Kleine Abrufe (je < 30 KB), stündlich.
Lizenz CC BY 4.0, Quelle energy-charts.info (Preise: Bundesnetzagentur | SMARD.de).
"""
from datetime import date, timedelta
from typing import Dict, List, Optional

from core import http, store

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


def fetch() -> dict:
    heute, morgen = date.today(), date.today() + timedelta(days=1)
    aus: Dict[str, object] = {}
    fehler: List[str] = []

    try:
        d = _get('signal', {'country': 'de'})
        aus['ampel'] = {'ts': [p['timestamp'][:16] for p in d.get('data') or []],
                        'anteil': [(p.get('values') or {}).get('share') for p in d.get('data') or []],
                        'stufe': [(p.get('values') or {}).get('signal') for p in d.get('data') or []]}
    except Exception as e:
        fehler.append(f'signal: {e}'[:160])

    for schluessel, pfad, params in (('preis_heute', 'price', {'bzn': 'DE-LU', 'start': heute.isoformat(), 'end': heute.isoformat()}),
                                     ('preis_morgen', 'price_next_day', {'bzn': 'DE-LU'})):
        try:
            d = _get(pfad, params)
            if pfad == 'price':                          # v2 /price: Feld day_ahead_price oder price
                feld = next(iter(((d.get('data') or [{}])[0].get('values') or {}).keys()), 'day_ahead_price')
            else:
                feld = 'day_ahead_price'
            r = _reihe(d, feld)
            if r['ts']:
                r['datum'] = r['ts'][0][:10]
                aus[schluessel] = r
        except Exception as e:
            fehler.append(f'{pfad}: {e}'[:160])

    prognose = {}
    for typ, kurz in PROGNOSE:
        try:
            d = _get('public_power_forecast', {'country': 'de', 'production_type': typ, 'forecast_type': 'day-ahead',
                                               'start': heute.isoformat(), 'end': morgen.isoformat()})
            r = _reihe(d, typ)
            if r['ts']:
                prognose[kurz] = r
        except Exception as e:
            fehler.append(f'forecast {typ}: {e}'[:160])
    if prognose:
        aus['prognose'] = prognose

    if not aus:
        raise RuntimeError('Energy-Charts live: nichts abrufbar; ' + '; '.join(fehler[:3]))
    aus['fehler'] = fehler
    aus['abgerufen'] = store.now_iso()
    return {'data': aus,
            'meta': {'source': 'Energy-Charts (Fraunhofer ISE), Schnittstelle v2; Preise: Bundesnetzagentur | SMARD.de',
                     'license': 'CC BY 4.0', 'url': 'https://energy-charts.info'}}
