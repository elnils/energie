"""Holt Stundenwerte (Erzeugung nach Quelle, Last, Preis) je Jahr von Energy-Charts und legt sie als npz ab.
Einmal im Jahr neu laufen lassen; das laufende Jahr wird immer neu geholt."""
import os, sys, time, json, datetime as dt
import numpy as np, requests

API = 'https://api.energy-charts.info'
ROH = os.path.join(os.path.dirname(os.path.abspath(__file__)), 'roh')
os.makedirs(ROH, exist_ok=True)
S = requests.Session()

GRUPPEN = {
    'braun': ['Fossil brown coal / lignite', 'Fossil brown coal'],
    'stein': ['Fossil hard coal'],
    'gas': ['Fossil gas'],
    'kern': ['Nuclear'],
    'oel': ['Fossil oil', 'Fossil coal-derived gas', 'Others', 'Waste', 'Geothermal'],
    'bio': ['Biomass'],
    'wasser': ['Hydro Run-of-River', 'Hydro water reservoir', 'Hydro pumped storage'],
    'wind_an': ['Wind onshore'],
    'wind_see': ['Wind offshore'],
    'solar': ['Solar'],
}


def get(path, params, timeout=180):
    for i in range(6):
        try:
            r = S.get(f'{API}/{path}', params=params, timeout=timeout)
            if r.status_code == 429:
                time.sleep(5 + 5 * i); continue
            r.raise_for_status(); return r.json()
        except Exception as e:
            print('  retry', path, params.get('start'), e); time.sleep(3 + 3 * i)
    raise RuntimeError(path)


def stuendlich(ts, vals, t0, n):
    """Mittelt Werte (MW) auf Stundenraster ab t0 (UTC-Sekunden)."""
    acc = np.zeros(n); cnt = np.zeros(n)
    ts = np.asarray(ts); v = np.array([np.nan if x is None else x for x in vals], float)
    idx = ((ts - t0) // 3600).astype(int)
    ok = (idx >= 0) & (idx < n) & ~np.isnan(v)
    np.add.at(acc, idx[ok], v[ok]); np.add.at(cnt, idx[ok], 1)
    out = np.full(n, np.nan); m = cnt > 0; out[m] = acc[m] / cnt[m]
    return out


def jahr(y, country='de', zones=None):
    f = os.path.join(ROH, f'{country}_{y}.npz')
    laufend = y >= dt.date.today().year
    if os.path.exists(f) and not laufend:
        return
    t0 = int(dt.datetime(y, 1, 1, tzinfo=dt.timezone.utc).timestamp()) - 3600   # 1.1. 00:00 Berlin
    n = (dt.date(y + 1, 1, 1) - dt.date(y, 1, 1)).days * 24
    teile = {}
    for q in range(4):                       # Quartale, damit die Antworten klein bleiben
        a = dt.date(y, 3 * q + 1, 1); b = (dt.date(y, 3 * q + 4, 1) if q < 3 else dt.date(y + 1, 1, 1)) - dt.timedelta(days=1)
        if a > dt.date.today(): break
        pw = get('public_power', {'country': country, 'start': a.isoformat(), 'end': b.isoformat()})
        ts = pw['unix_seconds']
        for p in pw['production_types']:
            teile.setdefault(p['name'], []).append((ts, p['data']))
        time.sleep(1.2)
    arr = {}
    for name, stuecke in teile.items():
        h = np.full(n, np.nan)
        for ts, v in stuecke:
            s = stuendlich(ts, v, t0, n); m = ~np.isnan(s); h[m] = s[m]
        arr[name] = h
    out = {}
    for g, namen in GRUPPEN.items():
        cols = [arr[x] for x in namen if x in arr]
        out[g] = np.nansum(np.vstack(cols), 0) if cols else np.zeros(n)
        if g == 'wasser' and 'Hydro pumped storage' in arr:
            pass
    out['last'] = arr.get('Load', np.full(n, np.nan))
    out['handel'] = arr.get('Cross border electricity trading', np.full(n, np.nan))
    out['pump_verbrauch'] = arr.get('Hydro pumped storage consumption', np.zeros(n))
    zones = zones or (['DE-LU'] if y > 2018 else (['DE-AT-LU', 'DE-LU'] if y == 2018 else ['DE-AT-LU']))
    preis = np.full(n, np.nan)
    for z in zones:
        d = get('price', {'bzn': z, 'start': f'{y}-01-01', 'end': f'{y}-12-31'})
        s = stuendlich(d['unix_seconds'], d['price'], t0, n); m = ~np.isnan(s) & np.isnan(preis); preis[m] = s[m]
        time.sleep(1.2)
    out['preis'] = preis
    np.savez_compressed(f, t0=t0, **out)
    print('ok', country, y, int(np.isfinite(out['last']).sum()), 'h Last', int(np.isfinite(preis).sum()), 'h Preis', flush=True)


def preise_zonen(y=2025):
    f = os.path.join(ROH, f'zonen_{y}.npz')
    if os.path.exists(f): return
    t0 = int(dt.datetime(y, 1, 1, tzinfo=dt.timezone.utc).timestamp()) - 3600
    n = (dt.date(y + 1, 1, 1) - dt.date(y, 1, 1)).days * 24
    out = {}
    for z in ['DE-LU', 'FR', 'NL', 'BE', 'AT', 'CH', 'CZ', 'PL', 'DK1', 'DK2', 'SE4', 'SE3', 'NO2', 'NO1', 'IT-North', 'ES', 'PT', 'HU', 'SI']:
        try:
            d = get('price', {'bzn': z, 'start': f'{y}-01-01', 'end': f'{y}-12-31'})
            out[z] = stuendlich(d['unix_seconds'], d['price'], t0, n)
            print('zone', z, int(np.isfinite(out[z]).sum()), flush=True)
        except Exception as e:
            print('zone fehlt', z, e)
        time.sleep(1.2)
    np.savez_compressed(f, **out)


def handel(y):
    f = os.path.join(ROH, f'handel_{y}.json')
    if os.path.exists(f) and y < dt.date.today().year: return
    d = get('cbet', {'country': 'de', 'start': f'{y}-01-01', 'end': f'{y}-12-31'})
    ts = d['unix_seconds']; dur = np.diff(ts + [ts[-1] + (ts[-1] - ts[-2])]) / 3600
    res = {}
    for c in d['countries']:
        v = np.array([0 if x is None else x for x in c['data']], float)
        res[c['name']] = round(float((v * dur).sum()) / 1000, 2)      # GW*h -> TWh (positiv = Import)
    json.dump(res, open(f, 'w'))
    print('handel', y, res, flush=True)
    time.sleep(1.2)


if __name__ == '__main__':
    for y in range(2015, dt.date.today().year + 1):
        jahr(y)
    for y in (2015, 2019, 2022, 2025):
        try: handel(y)
        except Exception as e: print('handel fehlt', y, e)
    preise_zonen(2025)
