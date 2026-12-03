"""
Länderdaten für die Länderwahl der Seite: dieselben Kennzahlen wie für Deutschland, soweit es
EU-weite Quellen gibt. Je Land data/laender/<iso>.json (Strom, Wetter – ändert sich bei jedem Lauf)
und <iso>_reihen.json (Eurostat, Oil Bulletin – wird nur bei neuem Abruf geschrieben, einmal am Tag);
die Seite lädt sie nur, wenn das Land gewählt ist. Dazu data/laender.json als Übersicht.

  Strom (Energy-Charts, Fraunhofer ISE, CC BY 4.0; Preise ENTSO-E/EPEX über Energy-Charts)
    erzeugung   öffentliche Nettoerzeugung je Träger und Last, stündlich, letzte 8 Tage
    preis       Day-Ahead je Gebotszone, stündlich, letzte 8 Tage und morgen (sobald veröffentlicht)
    handel      grenzüberschreitender Stromhandel je Nachbarland, Tagessummen (positiv = Import)
    ee_tag      Anteil Erneuerbarer an der Last, Tagesmittel des laufenden Jahres
    leistung    installierte Leistung je Träger, Jahreswerte
    ampel       Anteil Erneuerbarer an der Last und Ampelstufe, Viertelstunden heute
    prognose    Day-Ahead-Prognose Solar, Wind an Land/auf See und Last
  Reihen (Eurostat; EU-Kommission)
    Verbraucherpreise gesamt und Energie (HICP), Indizes Strom, Gas, Kraftstoffe, Erzeugerpreise,
    Endenergie nach Träger und Sektor (Energiebilanz), Preiserwartungen und Industrievertrauen
    (Konjunkturumfragen), Super 95, Diesel, Heizöl je Woche (Weekly Oil Bulletin)
  Wetter (Open-Meteo, CC BY 4.0): Hauptstadt, 5 Tage stündlich

Abgerufen wird nur, was fällig ist: Strom bei jedem Lauf, Ampel und Prognose alle drei Stunden,
Leistung wöchentlich, Eurostat und Oil Bulletin täglich, Wetter alle drei Stunden. Energy-Charts
begrenzt die Abfragerate; zwischen zwei Abfragen liegt eine kurze Pause.
"""
import io
import json
import os
import re
import time
from datetime import date, datetime, timedelta, timezone
from typing import Dict, List, Optional

from core import http, paths, store

EC = 'https://api.energy-charts.info'
EUROSTAT = 'https://ec.europa.eu/eurostat/api/dissemination/statistics/1.0/data/'
OIL_PAGE = 'https://energy.ec.europa.eu/data-and-analysis/weekly-oil-bulletin_en'
OPEN_METEO = 'https://api.open-meteo.com/v1/forecast'
ORDNER = os.path.join(paths.DATA_DIR, 'laender')

# iso: (Name, Energy-Charts-Land, Gebotszone, Eurostat-Code, Hauptstadt, Breite, Länge)
LAENDER = {
    'EU': ('EU', 'eu', None, 'EU27_2020', 'Brüssel', 50.85, 4.35),
    'AT': ('Österreich', 'at', 'AT', 'AT', 'Wien', 48.21, 16.37),
    'BE': ('Belgien', 'be', 'BE', 'BE', 'Brüssel', 50.85, 4.35),
    'CH': ('Schweiz', 'ch', 'CH', 'CH', 'Bern', 46.95, 7.45),
    'CZ': ('Tschechien', 'cz', 'CZ', 'CZ', 'Prag', 50.08, 14.44),
    'DK': ('Dänemark', 'dk', 'DK1', 'DK', 'Kopenhagen', 55.68, 12.57),
    'ES': ('Spanien', 'es', 'ES', 'ES', 'Madrid', 40.42, -3.70),
    'FR': ('Frankreich', 'fr', 'FR', 'FR', 'Paris', 48.86, 2.35),
    'IT': ('Italien', 'it', 'IT-North', 'IT', 'Rom', 41.90, 12.50),
    'NL': ('Niederlande', 'nl', 'NL', 'NL', 'Amsterdam', 52.37, 4.90),
    'NO': ('Norwegen', 'no', 'NO2', 'NO', 'Oslo', 59.91, 10.75),
    'PL': ('Polen', 'pl', 'PL', 'PL', 'Warschau', 52.23, 21.01),
    'SE': ('Schweden', 'se', 'SE3', 'SE', 'Stockholm', 59.33, 18.07),
}
PAUSE = 1.1                       # Sekunden zwischen Energy-Charts-Abfragen
BUDGET = int(os.environ.get('LAENDER_BUDGET', '480'))

# Eurostat: (id, Datensatz, Filter, Bezeichnung, Einheit, Gruppe)
EUROSTAT_REIHEN = [
    # HICP seit 2026 im Datensatz prc_hicp_minr (COICOP 2018, Basis 2025; Index 2015 = 100 weiter verfügbar)
    ('cpi_yoy', 'prc_hicp_minr', {'coicop18': 'TOTAL', 'unit': 'RCH_A'}, 'Verbraucherpreise insgesamt', '% zum Vorjahr', 'preise'),
    ('vpi_energy_yoy', 'prc_hicp_minr', {'coicop18': 'NRG', 'unit': 'RCH_A'}, 'Verbraucherpreise Energie', '% zum Vorjahr', 'preise'),
    ('hicp_nrg', 'prc_hicp_minr', {'coicop18': 'NRG', 'unit': 'I15'}, 'Verbraucherpreise Energie (Index)', 'Index 2015 = 100', 'vpi'),
    ('hicp_strom', 'prc_hicp_minr', {'coicop18': 'CP0451', 'unit': 'I15'}, 'Strom (Verbraucherpreisindex)', 'Index 2015 = 100', 'vpi'),
    ('hicp_gas', 'prc_hicp_minr', {'coicop18': 'CP0452', 'unit': 'I15'}, 'Gas (Verbraucherpreisindex)', 'Index 2015 = 100', 'vpi'),
    ('hicp_heizoel', 'prc_hicp_minr', {'coicop18': 'CP0453', 'unit': 'I15'}, 'Heizöl (Verbraucherpreisindex)', 'Index 2015 = 100', 'vpi'),
    ('hicp_kraftstoff', 'prc_hicp_minr', {'coicop18': 'CP0722', 'unit': 'I15'}, 'Kraftstoffe (Verbraucherpreisindex)', 'Index 2015 = 100', 'vpi'),
    ('ppi_yoy', 'sts_inppd_m', {'nace_r2': 'B-E36', 'unit': 'PCH_SM', 's_adj': 'NSA'}, 'Erzeugerpreise Industrie (Inland)', '% zum Vorjahr', 'preise'),
    ('pexp_ind', 'ei_bsin_m_r2', {'indic': 'BS-ISPE', 's_adj': 'SA'}, 'Preiserwartungen Industrie', 'Saldo', 'stimmung'),
    ('pexp_cons', 'ei_bsco_m', {'indic': 'BS-PT-NY', 's_adj': 'SA'}, 'Preiserwartungen Verbraucher', 'Saldo', 'stimmung'),
    ('conf_industry', 'ei_bssi_m_r2', {'indic': 'BS-ICI-BAL', 's_adj': 'SA'}, 'Vertrauen Industrie', 'Saldo', 'stimmung'),
]
FEC_QUELLE = [('fec_o4000xbio', 'O4000XBIO', 'Öl'), ('fec_g3000', 'G3000', 'Erdgas'), ('fec_e7000', 'E7000', 'Strom'),
              ('fec_h8000', 'H8000', 'Fernwärme'), ('fec_ra000', 'RA000', 'Erneuerbare direkt'),
              ('fec_kohle', 'C0000X0350-0370+C0350-0370', 'Kohle (inkl. Kokerei- und Hochofengas)')]
FEC_SEKTOR = [('fec_sek_fc_ind_e', 'FC_IND_E', 'Industrie'), ('fec_sek_fc_tra_e', 'FC_TRA_E', 'Verkehr'),
              ('fec_sek_fc_oth_hh_e', 'FC_OTH_HH_E', 'Haushalte'), ('fec_sek_fc_oth_cp_e', 'FC_OTH_CP_E', 'Gewerbe, Handel, Dienstleistungen')]


# ── Hilfen ─────────────────────────────────────────────────────────────────
def _ec(path: str, **params) -> Optional[dict]:
    """Energy-Charts mit Pause; 404 (keine Daten) gibt None zurück."""
    time.sleep(PAUSE)
    r = http.get_session().get(f'{EC}/{path}', params=params, timeout=90)
    if r.status_code == 404:
        return None
    r.raise_for_status()
    return r.json()


def _stunden(ts: List[int], werte: List[Optional[float]]):
    """Viertelstunden zu Stundenmitteln (Zeitstempel = volle Stunde)."""
    acc: Dict[int, List[float]] = {}
    for t, v in zip(ts, werte):
        if v is None:
            continue
        acc.setdefault(t - t % 3600, []).append(float(v))
    return {h: sum(a) / len(a) for h, a in acc.items()}


def _r(x, n=1):
    return None if x is None else round(x, n)


def _lese(pfad: str) -> dict:
    try:
        with open(pfad, encoding='utf-8') as fh:
            return (json.load(fh) or {}).get('data') or {}
    except Exception:
        return {}


def _alt(iso: str) -> dict:
    d = _lese(os.path.join(ORDNER, iso.lower() + '.json'))
    r = _lese(os.path.join(ORDNER, iso.lower() + '_reihen.json'))
    if r.get('reihen'):
        d['reihen'] = r['reihen']
    return d


def _schreibe(pfad: str, daten: dict, iso: str) -> None:
    with open(pfad + '.tmp', 'w', encoding='utf-8') as fh:
        json.dump({'updated': store.now_iso(), 'stale': False, 'data': daten,
                   'meta': {'source': 'Energy-Charts (Fraunhofer ISE), Eurostat, EU-Kommission, Open-Meteo', 'land': iso}},
                  fh, ensure_ascii=False, separators=(',', ':'))
    os.replace(pfad + '.tmp', pfad)


def _faellig(geladen: dict, teil: str, stunden: float) -> bool:
    try:
        return (datetime.now(timezone.utc) - datetime.fromisoformat(geladen[teil])).total_seconds() > stunden * 3600
    except Exception:
        return True


def _jetzt() -> str:
    return datetime.now(timezone.utc).isoformat(timespec='minutes')


# ── Strom (Energy-Charts) ──────────────────────────────────────────────────
def _erzeugung(land: str) -> Optional[dict]:
    """Letzte 8 Tage mit Daten (bei Verzug bis 60 Tage zurück), stündlich je Träger in MW."""
    heute = date.today()
    d = _ec('public_power', country=land, start=(heute - timedelta(days=8)).isoformat(), end=(heute + timedelta(days=1)).isoformat())
    if not d or len(d.get('unix_seconds') or []) < 24:
        d = _ec('public_power', country=land, start=(heute - timedelta(days=60)).isoformat(), end=heute.isoformat())
    ts = (d or {}).get('unix_seconds') or []
    if len(ts) < 24:
        return None
    ab = ts[-1] - 8 * 86400
    typen = {}
    for p in d.get('production_types') or []:
        n = p.get('name')
        if n in ('Residual load', 'Renewable share of generation'):
            continue
        h = _stunden([t for t in ts if t > ab], [v for t, v in zip(ts, p.get('data') or []) if t > ab])
        if h:
            typen[n] = h
    if not typen:
        return None
    alle = sorted(set().union(*[set(h) for h in typen.values()]))
    return {'ts': alle, 'typen': {n: [_r(h.get(t), 1 if n == 'Renewable share of load' else 0) for t in alle] for n, h in typen.items()},
            'bis': datetime.fromtimestamp(alle[-1], timezone.utc).isoformat(timespec='minutes')}


def _preis(bzn: str) -> Optional[dict]:
    heute = date.today()
    d = _ec('price', bzn=bzn, start=(heute - timedelta(days=8)).isoformat(), end=(heute + timedelta(days=1)).isoformat())
    if not d or not d.get('price'):
        return None
    h = _stunden(d['unix_seconds'], d['price'])
    ts = sorted(h)
    return {'bzn': bzn, 'ts': ts, 'v': [_r(h[t], 2) for t in ts]}


def _handel(land: str) -> Optional[dict]:
    heute = date.today()
    d = _ec('cbet', country=land, start=(heute - timedelta(days=8)).isoformat(), end=heute.isoformat())
    ts = (d or {}).get('unix_seconds') or []
    if len(ts) < 24:
        return None
    dt = [min(3600, max(0, (ts[i + 1] - ts[i]) if i + 1 < len(ts) else (ts[i] - ts[i - 1]))) / 3600 for i in range(len(ts))]
    tag = [datetime.fromtimestamp(t + 3600, timezone.utc).strftime('%Y-%m-%d') for t in ts]
    tage = sorted(set(tag))
    out = {}
    for c in d.get('countries') or []:
        s = {k: 0.0 for k in tage}
        for i, v in enumerate(c.get('data') or []):
            if v is not None:
                s[tag[i]] += v * dt[i]                 # GW × h = GWh
        out[c['name']] = [_r(s[k], 1) for k in tage]
    return {'tage': tage, 'partner': out, 'einheit': 'GWh', 'hinweis': 'positiv = Import, negativ = Export'}


def _ee_tag(land: str) -> Optional[dict]:
    d = _ec('ren_share_daily_avg', country=land)
    if not d or not d.get('data'):
        return None
    ts = d.get('days') or d.get('unix_seconds') or []
    werte = d['data']
    if ts and isinstance(ts[0], (int, float)):
        daten = [datetime.fromtimestamp(t + 3600, timezone.utc).strftime('%Y-%m-%d') for t in ts]
    elif ts:                                  # „TT.MM.JJJJ“
        daten = ['-'.join(reversed(str(x)[:10].split('.'))) if '.' in str(x) else str(x)[:10] for x in ts]
    else:                                     # nur Werte: ab 1. Januar fortlaufend
        j0 = date(date.today().year, 1, 1)
        daten = [(j0 + timedelta(days=i)).isoformat() for i in range(len(werte))]
    return {'daten': daten, 'anteil': [_r(v) for v in werte]}


def _leistung(land: str) -> Optional[dict]:
    d = _ec('installed_power', country=land, time_step='yearly', installation_decommission='false')
    if not d or not d.get('time'):
        return None
    return {'jahre': [int(j) for j in d['time']],
            'typen': {p['name']: [_r(v, 2) for v in (p.get('data') or [])] for p in d.get('production_types') or []}}


def _ampel(land: str) -> Optional[dict]:
    d = _ec('signal', country=land)
    ts = (d or {}).get('unix_seconds') or []
    if not ts:
        return None
    return {'ts': ts, 'anteil': [_r(v) for v in d.get('share') or []], 'stufe': d.get('signal') or []}


def _prognose(land: str) -> Optional[dict]:
    out = {}
    for typ, kurz in (('solar', 'solar'), ('wind_onshore', 'wind_an'), ('wind_offshore', 'wind_see'), ('load', 'last')):
        try:
            d = _ec('public_power_forecast', country=land, production_type=typ, forecast_type='day-ahead')
        except Exception:
            d = None
        if d and d.get('unix_seconds'):
            h = _stunden(d['unix_seconds'], d.get('forecast_values') or [])
            ts = sorted(h)
            out[kurz] = {'ts': ts, 'v': [_r(h[t], 0) for t in ts]}
    return out or None


# ── Eurostat ───────────────────────────────────────────────────────────────
def _eurostat_multi(dataset: str, flt: dict, geos: List[str], seit: Optional[str] = None) -> Dict[str, Dict[str, float]]:
    """Ein Abruf für alle Länder: {geo: {zeit: wert}}."""
    params = [('geo', g) for g in geos] + list(flt.items())
    if seit:
        params.append(('sinceTimePeriod', seit))
    r = http.get_session().get(EUROSTAT + dataset, params=params, timeout=120)
    r.raise_for_status()
    d = r.json()
    ids, size = d['id'], d['size']
    inv = {dim: {p: k for k, p in d['dimension'][dim]['category']['index'].items()} for dim in ids}
    out: Dict[str, Dict[str, float]] = {}
    for k, v in (d.get('value') or {}).items():
        k = int(k)
        pos = []
        for sz in reversed(size):
            pos.append(k % sz)
            k //= sz
        pos = dict(zip(ids, reversed(pos)))
        out.setdefault(inv['geo'][pos['geo']], {})[inv['time'][pos['time']]] = float(v)
    return out


def _zeit(t: str) -> str:
    return t + '-01' if len(t) == 7 else (t + '-01-01' if len(t) == 4 else t)


def _reihen_eurostat(geos: List[str]) -> Dict[str, Dict[str, dict]]:
    """{geo: {id: {label, unit, group, quelle, series}}} für alle Eurostat-Reihen."""
    out: Dict[str, Dict[str, dict]] = {}
    fehler = []

    def add(geo, sid, label, unit, group, quelle, pairs):
        p = [{'date': _zeit(t), 'v': round(v, 3)} for t, v in sorted(pairs) if v is not None]
        if p:
            out.setdefault(geo, {})[sid] = {'label': label, 'unit': unit, 'group': group, 'quelle': quelle, 'series': p}

    for sid, ds, flt, label, unit, group in EUROSTAT_REIHEN:
        try:
            quelle = 'EU-Kommission, Konjunkturumfragen (über Eurostat)' if group == 'stimmung' else 'Eurostat'
            for geo, werte in _eurostat_multi(ds, flt, geos, '2005-01').items():
                add(geo, sid, label, unit, group, quelle, werte.items())
        except Exception as e:
            fehler.append(f'{sid}: {type(e).__name__}')
    for sid, siec, label in FEC_QUELLE:
        try:
            teile = [_eurostat_multi('nrg_bal_c', {'nrg_bal': 'FC_E', 'siec': x, 'unit': 'GWH'}, geos) for x in siec.split('+')]
            for geo in geos:
                ws = [t.get(geo) or {} for t in teile]
                jahre = set.intersection(*(set(w) for w in ws)) if ws else set()
                add(geo, sid, label, 'TWh', 'endenergie_quelle', 'Eurostat, Energiebilanz', ((j, sum(w[j] for w in ws) / 1000) for j in jahre))
        except Exception as e:
            fehler.append(f'{sid}: {type(e).__name__}')
    for sid, bal, label in FEC_SEKTOR:
        try:
            for geo, werte in _eurostat_multi('nrg_bal_c', {'nrg_bal': bal, 'siec': 'TOTAL', 'unit': 'GWH'}, geos).items():
                add(geo, sid, label, 'TWh', 'endenergie_sektor', 'Eurostat, Energiebilanz', ((j, v / 1000) for j, v in werte.items()))
        except Exception as e:
            fehler.append(f'{sid}: {type(e).__name__}')
    out['_fehler'] = fehler
    return out


# ── Weekly Oil Bulletin ────────────────────────────────────────────────────
def _oil_bulletin() -> Dict[str, Dict[str, list]]:
    """{land: {'euro95'|'diesel'|'heating_oil': [(datum, €/l)]}} für alle Länder der Tabelle."""
    import openpyxl
    s = http.get_session()
    seite = s.get(OIL_PAGE, timeout=40).text
    m = re.search(r'href="([^"]*Prices_History[^"]*\.xlsx)"', seite)
    if not m:
        raise RuntimeError('Oil Bulletin: Download-Link nicht gefunden')
    url = m.group(1) if m.group(1).startswith('http') else 'https://energy.ec.europa.eu' + m.group(1)
    xl = s.get(url, timeout=180)
    xl.raise_for_status()
    ws = openpyxl.load_workbook(io.BytesIO(xl.content), read_only=True, data_only=True)['Prices with taxes']
    zeilen = list(ws.iter_rows(values_only=True))
    kopf = [str(k or '') for k in zeilen[0]]
    spalten = {}
    for i, k in enumerate(kopf):
        mm = re.fullmatch(r'([A-Z]{2}|EU\w*)_price_with_tax_(euro95|diesel|heating_oil)', k)
        if mm:
            land = 'EU' if mm.group(1).startswith('EU') else mm.group(1)
            if land == 'EU' and 'EU' in {x[0] for x in spalten.values()} and mm.group(1) != 'EU':
                continue
            spalten[i] = (land, mm.group(2))
    out: Dict[str, Dict[str, list]] = {}
    for z in zeilen[3:]:
        if not isinstance(z[0], datetime):
            continue
        d = z[0].strftime('%Y-%m-%d')
        for i, (land, art) in spalten.items():
            v = z[i] if i < len(z) else None
            if isinstance(v, (int, float)) and 300 < v < 5000:            # € je 1000 Liter
                out.setdefault(land, {}).setdefault(art, []).append((d, v / 1000))
    return out


# ── Wetter ─────────────────────────────────────────────────────────────────
def _wetter(lat: float, lon: float) -> Optional[dict]:
    r = http.get_session().get(OPEN_METEO, params={
        'latitude': lat, 'longitude': lon,
        'current': 'temperature_2m,wind_speed_10m,direct_radiation,relative_humidity_2m',
        'hourly': 'temperature_2m,wind_speed_100m,direct_radiation,cloud_cover,precipitation_probability',
        'daily': 'temperature_2m_max,temperature_2m_min,precipitation_sum,wind_speed_10m_max,shortwave_radiation_sum',
        'forecast_days': 5, 'timezone': 'Europe/Berlin'}, timeout=20)
    r.raise_for_status()
    return r.json()


# ── Ablauf ─────────────────────────────────────────────────────────────────
def fetch() -> dict:
    os.makedirs(ORDNER, exist_ok=True)
    t0 = time.time()
    alt = {iso: _alt(iso) for iso in LAENDER}
    neu = {iso: dict(alt[iso]) for iso in LAENDER}
    for iso in LAENDER:
        neu[iso]['geladen'] = dict(alt[iso].get('geladen') or {})
        neu[iso]['fehler'] = []
    hinweise = []

    # Eurostat und Oil Bulletin einmal am Tag für alle Länder zugleich
    reihen_neu = any(_faellig(neu[i]['geladen'], 'reihen', 20) for i in LAENDER)
    if reihen_neu:
        geos = [v[3] for v in LAENDER.values()]
        try:
            es = _reihen_eurostat(geos)
            hinweise += es.pop('_fehler', [])
            for iso, v in LAENDER.items():
                r = dict((neu[iso].get('reihen') or {}))
                r.update(es.get(v[3]) or {})
                neu[iso]['reihen'] = r
                neu[iso]['geladen']['reihen'] = _jetzt()
        except Exception as e:
            hinweise.append(f'Eurostat: {type(e).__name__}: {e}'[:200])
        try:
            wob = _oil_bulletin()
            for iso in LAENDER:
                w = wob.get(iso) or {}
                r = neu[iso].setdefault('reihen', {})
                for art, sid, label in (('euro95', 'fuel_e95', 'Super 95 (Wochenwert)'), ('diesel', 'fuel_diesel', 'Diesel (Wochenwert)'),
                                        ('heating_oil', 'fuel_heating', 'Heizöl (Wochenwert)')):
                    if w.get(art):
                        r[sid] = {'label': label, 'unit': '€/Liter', 'group': 'kraftstoff', 'quelle': 'EU-Kommission, Weekly Oil Bulletin',
                                  'series': [{'date': d, 'v': round(v, 4)} for d, v in sorted(w[art])]}
        except Exception as e:
            hinweise.append(f'Oil Bulletin: {type(e).__name__}: {e}'[:200])

    # Je Land: Strom und Wetter; älteste zuerst, solange das Zeitbudget reicht
    reihenfolge = sorted(LAENDER, key=lambda i: neu[i]['geladen'].get('strom') or '')
    for iso in reihenfolge:
        if time.time() - t0 > BUDGET:
            hinweise.append(f'Zeitbudget erreicht, {iso} und folgende beim nächsten Lauf')
            break
        name, land, bzn, _, stadt, lat, lon = LAENDER[iso]
        x, g = neu[iso], neu[iso]['geladen']
        x['name'], x['iso'] = name, iso

        def teil(schluessel, fn, *args, stunden=0.0):
            if stunden and not _faellig(g, schluessel, stunden) and x.get(schluessel):
                return
            try:
                v = fn(*args)
                if v:
                    x[schluessel] = v
                    g[schluessel] = _jetzt()
            except Exception as e:
                x['fehler'].append(f'{schluessel}: {type(e).__name__}: {e}'[:160])

        teil('erzeugung', _erzeugung, land)
        if bzn:
            teil('preis', _preis, bzn)
        teil('handel', _handel, land)
        teil('ee_tag', _ee_tag, land, stunden=6)
        teil('leistung', _leistung, land, stunden=24 * 6)
        teil('ampel', _ampel, land, stunden=3)
        teil('prognose', _prognose, land, stunden=3)
        teil('wetter', _wetter, lat, lon, stunden=3)
        if x.get('wetter'):
            x['wetter_ort'] = stadt
        g['strom'] = _jetzt()
        _schreibe(os.path.join(ORDNER, iso.lower() + '.json'), {k: v for k, v in x.items() if k != 'reihen'}, iso)

    # Reihen getrennt und nur, wenn sie neu abgerufen wurden (große Datei, ändert sich einmal am Tag)
    if reihen_neu:
        for iso in LAENDER:
            if neu[iso].get('reihen'):
                _schreibe(os.path.join(ORDNER, iso.lower() + '_reihen.json'), {'reihen': neu[iso]['reihen'], 'iso': iso}, iso)

    uebersicht = {iso: {'name': LAENDER[iso][0], 'strom': neu[iso]['geladen'].get('strom'),
                        'erzeugung_bis': (neu[iso].get('erzeugung') or {}).get('bis'),
                        'teile': sorted(k for k in ('erzeugung', 'preis', 'handel', 'ee_tag', 'leistung', 'ampel', 'prognose', 'wetter', 'reihen') if neu[iso].get(k)),
                        'fehler': neu[iso]['fehler']} for iso in LAENDER}
    if not any(v['teile'] for v in uebersicht.values()):
        raise RuntimeError('Länderdaten: nichts abrufbar; ' + '; '.join(hinweise[:3]))
    return {'data': {'laender': uebersicht, 'hinweise': hinweise},
            'meta': {'source': 'Energy-Charts (Fraunhofer ISE), Eurostat, EU-Kommission (Weekly Oil Bulletin), Open-Meteo',
                     'license': 'CC BY 4.0 (Energy-Charts, Open-Meteo); Eurostat-Weiterverwendung'}}
