"""Energiewetter: Wettergitter (Open-Meteo) für Deutschland und Europa, Windleistung je Gitterzelle (MaStR), Solar-Gewichte,
Ist-Werte und amtliche Prognosen (Energy-Charts), Preismodell aus den letzten 12 Monaten. Mit python3 -I starten.
Die Seite lädt Open-Meteo später selbst live nach; diese Datei ist nur der Startstand."""
import json, os, math, time, datetime as dt, re
import numpy as np, requests
HIER = os.path.dirname(os.path.abspath(__file__)); ROH = os.path.join(HIER, 'roh'); S = requests.Session(); out = {}
OM = 'https://api.open-meteo.com/v1/forecast'; EC = 'https://api.energy-charts.info/'


def gitter(lat0, lat1, lon0, lon1, d):
    return [(round(la, 2), round(lo, 2)) for la in np.arange(lat0, lat1 + 1e-6, d) for lo in np.arange(lon0, lon1 + 1e-6, d)]


def om(pkte, var, past, fut):
    res = []
    for i in range(0, len(pkte), 100):
        tl = pkte[i:i + 100]
        for v in range(5):
            try:
                r = S.get(OM, params={'latitude': ','.join(str(p[0]) for p in tl), 'longitude': ','.join(str(p[1]) for p in tl), 'hourly': ','.join(var),
                                      'past_days': past, 'forecast_days': fut, 'wind_speed_unit': 'ms', 'timezone': 'GMT'}, timeout=120)
                r.raise_for_status(); j = r.json(); res += j if isinstance(j, list) else [j]; break
            except Exception as e: print('retry', e); time.sleep(5)
        time.sleep(.7)
    return res


DE = gitter(47.25, 55.25, 5.75, 15.25, .5); VAR = ['wind_speed_100m', 'wind_direction_100m', 'shortwave_radiation', 'temperature_2m', 'cloud_cover']
r = om(DE, VAR, 3, 7)
t = r[0]['hourly']['time']; out['zeit'] = [t[0], len(t)]
out['de'] = {'gitter': DE, 'd': .5, 'box': [47.25, 55.25, 5.75, 15.25],
             'u': [], 'v': [], 'rad': [], 'temp': [], 'wolke': []}
for p in r:
    h = p['hourly']; ws = np.array(h['wind_speed_100m'], float); wd = np.radians(np.array(h['wind_direction_100m'], float))
    out['de']['u'].append(np.round(-ws * np.sin(wd), 1).tolist()); out['de']['v'].append(np.round(-ws * np.cos(wd), 1).tolist())
    out['de']['rad'].append([round(x or 0) for x in h['shortwave_radiation']]); out['de']['temp'].append([round(x, 1) if x is not None else None for x in h['temperature_2m']])
    out['de']['wolke'].append([round(x or 0) for x in h['cloud_cover']])
print('DE', len(DE), 'Punkte,', len(t), 'Stunden ab', t[0])
EU = gitter(36.0, 70.5, -10.5, 31.5, 1.5)
r = om(EU, ['wind_speed_100m', 'wind_direction_100m', 'shortwave_radiation', 'temperature_2m'], 3, 7)
out['eu'] = {'gitter': EU, 'd': 1.5, 'box': [36.0, 70.5, -10.5, 31.5], 'u': [], 'v': [], 'rad': [], 'temp': []}
for p in r:
    h = p['hourly']; ws = np.array(h['wind_speed_100m'], float); wd = np.radians(np.array(h['wind_direction_100m'], float))
    out['eu']['u'].append(np.round(-ws * np.sin(wd), 1).tolist()); out['eu']['v'].append(np.round(-ws * np.cos(wd), 1).tolist())
    out['eu']['rad'].append([round(x or 0) for x in h['shortwave_radiation']]); out['eu']['temp'].append([round(x) if x is not None else None for x in h['temperature_2m']])
print('EU', len(EU))

# Windleistung je Gitterzelle (MW), nächstgelegene Zelle
w = json.load(open(os.path.join(ROH, 'mastr_wind.json'))); idx = {p: i for i, p in enumerate(DE)}; cap = [0.0] * len(DE); nord = [0.0] * len(DE)
for e in w:
    la, lo = e.get('Breitengrad'), e.get('Laengengrad')
    if not la or not lo: continue
    k = (round(round((la - 47.25) / .5) * .5 + 47.25, 2), round(round((lo - 5.75) / .5) * .5 + 5.75, 2))
    if k in idx: cap[idx[k]] += (e.get('Nettonennleistung') or 0) / 1000
out['de']['wind_mw'] = [round(c, 1) for c in cap]
# Solar-Gewichte: halb Einwohner, halb Fläche der Gemeinden (Näherung, wird national kalibriert)
d4 = json.load(open(os.path.join(HIER, 'daten4.json'))); sol = [0.0] * len(DE)
lon0, lat0, lon1, lat1 = 5.7, 47.2, 15.2, 55.1; kk = math.cos(math.radians((lat0 + lat1) / 2)); sx = 1000 / ((lon1 - lon0) * kk)
EW = sum(v['ew'] or 0 for v in d4['werte'].values()); KM = sum(v['km2'] or 0 for v in d4['werte'].values())
for a, pf in d4['pfade'].items():
    v = d4['werte'].get(a)
    if not v: continue
    z = [float(x) for x in re.findall(r'-?\d+\.?\d*', pf)]; x, y = np.mean(z[0::2]), np.mean(z[1::2])
    lo, la = lon0 + x / (kk * sx), lat1 - y / sx
    k = (round(round((la - 47.25) / .5) * .5 + 47.25, 2), round(round((lo - 5.75) / .5) * .5 + 5.75, 2))
    if k in idx: sol[idx[k]] += .5 * (v['ew'] or 0) / EW + .5 * (v['km2'] or 0) / KM
out['de']['sol_w'] = [round(s, 5) for s in sol]
print('Wind im Gitter', round(sum(cap) / 1000, 1), 'GW; Solar-Gewicht', round(sum(sol), 3))

# Ist-Werte und Prognosen (Energy-Charts)
t0 = dt.datetime.fromisoformat(t[0]).replace(tzinfo=dt.timezone.utc); T0 = int(t0.timestamp())
def stuendlich(us, vals):
    o = {}
    for u, v in zip(us, vals):
        if v is None: continue
        h = (u - T0) // 3600
        if 0 <= h < len(t): o.setdefault(h, []).append(v)
    return {h: sum(v) / len(v) for h, v in o.items()}
pp = S.get(EC + 'public_power', params={'country': 'de', 'start': t0.strftime('%Y-%m-%d'), 'end': (t0 + dt.timedelta(days=10)).strftime('%Y-%m-%d')}, timeout=120).json()
ist = {}
for p in pp['production_types']:
    n = p['name']
    key = {'Wind offshore': 'see', 'Wind onshore': 'an', 'Solar': 'solar', 'Load': 'last', 'Residual load': None}.get(n)
    if key: ist[key] = stuendlich(pp['unix_seconds'], p['data'])
pr = S.get(EC + 'price', params={'bzn': 'DE-LU', 'start': t0.strftime('%Y-%m-%d'), 'end': (t0 + dt.timedelta(days=10)).strftime('%Y-%m-%d')}, timeout=120).json()
ist['preis'] = stuendlich(pr['unix_seconds'], pr['price'])
L = len(t); arr = lambda d: [round(d[h], 1) if h in d else None for h in range(L)]
out['ist'] = {k: arr(v) for k, v in ist.items()}
print('Ist', {k: sum(x is not None for x in v) for k, v in out['ist'].items()})
prog = {}
for pt, key in (('wind_onshore', 'an'), ('wind_offshore', 'see'), ('solar', 'solar'), ('load', 'last')):
    try:
        j = S.get(EC + 'public_power_forecast', params={'country': 'de', 'production_type': pt, 'forecast_type': 'day-ahead'}, timeout=120).json()
        prog[key] = arr(stuendlich(j['unix_seconds'], j['forecast_values']))
    except Exception as e: print('prog fehlt', pt, e)
out['prog'] = prog
# Preismodell: Preis je Residuallast-Klasse (letzte 12 Monate)
Z = [np.load(os.path.join(ROH, f'de_{y}.npz')) for y in (2025, 2026)]
cat = lambda k: np.concatenate([z[k] for z in Z])
res = (cat('last') - cat('wind_an') - cat('wind_see') - cat('solar')) / 1000; preis = cat('preis'); ok = ~np.isnan(res) & ~np.isnan(preis)
ende = np.where(ok)[0][-1]; sel = np.zeros_like(ok); sel[max(0, ende - 8760):ende + 1] = True; sel &= ok
kl = []
for lo in range(-30, 80, 2):
    m = sel & (res >= lo) & (res < lo + 2)
    if m.sum() >= 15: kl.append([lo + 1, *[round(float(np.percentile(preis[m], q)), 1) for q in (10, 50, 90)], int(m.sum())])
out['preismodell'] = kl
# Residuallast-Verteilung, Last-Muster (Stunde × Werktag/Wochenende) aus dem letzten Jahr
last = cat('last')[sel] / 1000; st0 = Z[0]['t0']; zeit = (np.arange(len(res)) * 3600 + int(st0))[sel]
tag = ((zeit // 86400) + 4) % 7; std = ((zeit + 3600) // 3600) % 24
out['lastmuster'] = [[round(float(np.mean(last[(std == h) & ((tag >= 5) == we)])), 1) for h in range(24)] for we in (False, True)]
out['kapaz'] = {'wind': round(sum(cap) / 1000, 1), 'solar': None}
for ts in ('monthly', 'yearly'):
    try:
        ip = S.get(EC + 'installed_power', params={'country': 'de', 'time_step': ts, 'installation_decommission': 'false'}, timeout=120).json()
        for p in ip['production_types']:
            if p['name'] in ('Solar', 'Wind onshore', 'Wind offshore', 'Battery Storage (Power)'):
                v = [x for x in p['data'] if x is not None]; out['kapaz'][p['name']] = v[-1] if v else None
        break
    except Exception as e: print('installed', ts, e)
print('Kapazität', out['kapaz'])
out['stand'] = dt.datetime.now(dt.timezone.utc).isoformat(timespec='minutes')
json.dump(out, open(os.path.join(HIER, 'daten10.json'), 'w'), separators=(',', ':'))
print('Größe', os.path.getsize(os.path.join(HIER, 'daten10.json')) // 1024, 'KB')
