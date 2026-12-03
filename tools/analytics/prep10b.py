"""Energiewetter, belastbarer: Eichung auf 60 Tagen, Preismodell aus den letzten 60 Tagen, Spanne aus drei Wettermodellen,
gemessene Grenzflüsse, Windpark-Cluster und Ortslichter. Ergänzt daten10.json. Mit python3 -I starten."""
import json, os, math, time, re, datetime as dt
import numpy as np, requests
H = os.path.dirname(os.path.abspath(__file__)); ROH = os.path.join(H, 'roh'); S = requests.Session()
D = json.load(open(os.path.join(H, 'daten10.json'))); G = D['de']['gitter']; CAP = np.array(D['de']['wind_mw']); SW = np.array(D['de']['sol_w'])
OM = 'https://api.open-meteo.com/v1/forecast'; EC = 'https://api.energy-charts.info/'
T0 = dt.datetime.fromisoformat(D['zeit'][0]).replace(tzinfo=dt.timezone.utc); L = D['zeit'][1]


def om(params, n=100):
    res = []
    for i in range(0, len(G), n):
        tl = G[i:i + n]; p = dict(params, latitude=','.join(str(q[0]) for q in tl), longitude=','.join(str(q[1]) for q in tl), wind_speed_unit='ms', timezone='GMT')
        for k in range(8):
            r = S.get(OM, params=p, timeout=180)
            if r.status_code == 200: break
            print('warte', r.status_code, r.text[:120]); time.sleep(30 + 15 * k)
        r.raise_for_status(); j = r.json(); res += j if isinstance(j, list) else [j]; time.sleep(4)
    return res


# 1) Rückblick 60 Tage: Wind und Einstrahlung
rb = om({'hourly': 'wind_speed_100m,shortwave_radiation', 'past_days': 60, 'forecast_days': 1})
zt = [dt.datetime.fromisoformat(t).replace(tzinfo=dt.timezone.utc) for t in rb[0]['hourly']['time']]
V = np.array([p['hourly']['wind_speed_100m'] for p in rb], float); R = np.array([[x or 0 for x in p['hourly']['shortwave_radiation']] for p in rb], float)
print('Rückblick', V.shape, zt[0], zt[-1])
# Ist-Werte 60 Tage
a, b = zt[0].strftime('%Y-%m-%d'), (zt[-1] + dt.timedelta(days=1)).strftime('%Y-%m-%d')
pp = S.get(EC + 'public_power', params={'country': 'de', 'start': a, 'end': b}, timeout=180).json()
pr = S.get(EC + 'price', params={'bzn': 'DE-LU', 'start': a, 'end': b}, timeout=180).json()
z0 = int(zt[0].timestamp())
def stuendlich(us, vals, n):
    s, c = np.zeros(n), np.zeros(n)
    for u, v in zip(us, vals):
        if v is None: continue
        h = (u - z0) // 3600
        if 0 <= h < n: s[h] += v; c[h] += 1
    o = np.full(n, np.nan); o[c > 0] = s[c > 0] / c[c > 0]; return o
n = len(zt); ist = {}
for p in pp['production_types']:
    k = {'Wind offshore': 'see', 'Wind onshore': 'an', 'Solar': 'solar', 'Load': 'last'}.get(p['name'])
    if k: ist[k] = stuendlich(pp['unix_seconds'], p['data'], n) / 1000
ist['preis'] = stuendlich(pr['unix_seconds'], pr['price'], n)
wind_ist = ist['an'] + ist['see']
# 2) Flotten-Kennlinie anpassen: cf(α·v) mit Nennwind vr, Faktor k (kleinste Quadrate)
def kurve(v, vr):
    v = np.asarray(v); c = np.clip((v ** 3 - 27) / (vr ** 3 - 27), 0, 1); c[v < 3] = 0; c[v > 25] = 0; return c
def flotte(v, vr): return .25 * kurve(v - 1.6, vr) + .5 * kurve(v, vr) + .25 * kurve(v + 1.6, vr)
ok = ~np.isnan(wind_ist); best = None
for al in np.arange(1.0, 1.36, .02):
    for vr in np.arange(9.5, 13.1, .25):
        sim = (CAP[:, None] * flotte(V * al, vr)).sum(0) / 1000; k = (sim[ok] @ wind_ist[ok]) / (sim[ok] @ sim[ok]); e = np.mean((k * sim[ok] - wind_ist[ok]) ** 2)
        if best is None or e < best[0]: best = (e, al, vr, k)
_, AL, VR, KW = best; simW = KW * (CAP[:, None] * flotte(V * AL, VR)).sum(0) / 1000
def guete(s, i):
    m = ~np.isnan(i); s, i = s[m], i[m]; return {'r2': round(1 - np.sum((s - i) ** 2) / np.sum((i - i.mean()) ** 2), 3), 'mae': round(float(np.mean(np.abs(s - i))), 2), 'bias': round(float(np.mean(s - i)), 2), 'n': int(m.sum()), 'mittel': round(float(i.mean()), 1)}
okS = ~np.isnan(ist['solar']); simS0 = (SW[:, None] * R).sum(0); KS = (simS0[okS] @ ist['solar'][okS]) / (simS0[okS] @ simS0[okS]); simS = KS * simS0
print('Wind: α', round(AL, 2), 'Nennwind', VR, 'k', round(KW, 3), guete(simW, wind_ist), '| Solar k', round(KS, 4), guete(simS, ist['solar']))
# 3) Preismodell aus den letzten 60 Tagen: Preis je Residuallast (gemessen), monoton geglättet
res = ist['last'] - wind_ist - ist['solar']; m = ~np.isnan(res) & ~np.isnan(ist['preis']); rr, pp_ = res[m], ist['preis'][m]
kl = []
for lo in np.arange(np.floor(rr.min()), rr.max(), 2.5):
    s = (rr >= lo) & (rr < lo + 2.5)
    if s.sum() >= 12: kl.append([round(lo + 1.25, 2), *[float(np.percentile(pp_[s], q)) for q in (10, 50, 90)], int(s.sum())])
for j in (1, 2, 3):   # monoton steigend (Merit-Order)
    for i in range(1, len(kl)): kl[i][j] = max(kl[i][j], kl[i - 1][j])
kl = [[x[0], round(x[1], 1), round(x[2], 1), round(x[3], 1), x[4]] for x in kl]
def pv(r):
    xs = [k[0] for k in kl]; return np.interp(r, xs, [k[2] for k in kl])
pm = pv(rr); pg = {'mae': round(float(np.mean(np.abs(pm - pp_))), 1), 'r2': round(1 - np.sum((pm - pp_) ** 2) / np.sum((pp_ - pp_.mean()) ** 2), 2), 'n': int(m.sum())}
print('Preis', pg, kl[:2], kl[-2:])
# Rückblick für die Seite (stündlich, 60 Tage)
r1 = lambda a: [None if np.isnan(x) else round(float(x), 1) for x in a]
D['rueck'] = {'t0': zt[0].isoformat()[:16], 'wind_sim': r1(simW), 'wind_ist': r1(wind_ist), 'sol_sim': r1(simS), 'sol_ist': r1(ist['solar']), 'preis_ist': r1(ist['preis']), 'preis_sim': r1(np.where(np.isnan(res), np.nan, pv(np.nan_to_num(res))))}
D['eich'] = {'alpha': round(AL, 3), 'vr': VR, 'kw': round(KW, 4), 'ks': round(float(KS), 6), 'wind': guete(simW, wind_ist), 'sonne': guete(simS, ist['solar']), 'preis': pg, 'tage': round(n / 24)}
D['preismodell60'] = kl
# 4) Spanne aus drei Wettermodellen (nur Vorhersage)
MOD = ['icon_seamless', 'ecmwf_ifs025', 'gfs_seamless']
mm = om({'hourly': 'wind_speed_100m,shortwave_radiation', 'models': ','.join(MOD), 'forecast_days': 8, 'past_days': 0}, n=50)
mt = [dt.datetime.fromisoformat(t).replace(tzinfo=dt.timezone.utc) for t in mm[0]['hourly']['time']]; off = int((mt[0] - T0).total_seconds() // 3600)
band = {}
for mo in MOD:
    v = np.array([[x if x is not None else np.nan for x in p['hourly'][f'wind_speed_100m_{mo}']] for p in mm], float)
    rd = np.array([[x if x is not None else np.nan for x in p['hourly'][f'shortwave_radiation_{mo}']] for p in mm], float)
    w = KW * (CAP[:, None] * flotte(np.nan_to_num(v) * AL, VR)).sum(0) / 1000; w[np.isnan(v).all(0)] = np.nan
    s = KS * (SW[:, None] * np.nan_to_num(rd)).sum(0); s[np.isnan(rd).all(0)] = np.nan
    band[mo] = {'wind': [None] * L, 'sonne': [None] * L}
    for i in range(len(mt)):
        h = off + i
        if 0 <= h < L: band[mo]['wind'][h] = None if np.isnan(w[i]) else round(float(w[i]), 1); band[mo]['sonne'][h] = None if np.isnan(s[i]) else round(float(s[i]), 1)
    print(mo, 'Wind Ø', round(float(np.nanmean(w)), 1), 'GW')
D['modelle'] = band
# 5) Gemessene Grenzflüsse im Fenster (Energy-Charts cbet)
try:
    cb = S.get(EC + 'cbet', params={'country': 'de', 'start': T0.strftime('%Y-%m-%d'), 'end': (T0 + dt.timedelta(days=10)).strftime('%Y-%m-%d')}, timeout=180).json()
    z0 = int(T0.timestamp()); fl = {}
    for c in cb['countries']:
        if c['name'] in ('sum', 'Sum'): continue
        o = stuendlich(cb['unix_seconds'], c['data'], L); fl[c['name']] = r1(o)
    D['fluss'] = fl; print('Grenzflüsse', list(fl)[:12])
except Exception as e: print('cbet fehlt', e)
# 6) Windpark-Cluster (0,1°) und Ortslichter
w = json.load(open(os.path.join(ROH, 'mastr_wind.json'))); cl = {}
for e in w:
    la, lo = e.get('Breitengrad'), e.get('Laengengrad')
    if la and lo: k = (round(la * 10) / 10, round(lo * 10) / 10); cl[k] = cl.get(k, 0) + (e.get('Nettonennleistung') or 0) / 1000
gi = {(round(q[0], 2), round(q[1], 2)): i for i, q in enumerate(G)}
def zelle(la, lo): return gi.get((round(round((la - 47.25) / .5) * .5 + 47.25, 2), round(round((lo - 5.75) / .5) * .5 + 5.75, 2)), -1)
D['parks'] = [[la, lo, round(mw, 1), zelle(la, lo)] for (la, lo), mw in cl.items() if mw >= 1]
d4 = json.load(open(os.path.join(H, 'daten4.json'))); lon0, lat1 = 5.7, 55.1; kk = math.cos(math.radians((47.2 + 55.1) / 2)); sx = 1000 / ((15.2 - 5.7) * kk); orte = []
for a, pf in d4['pfade'].items():
    v = d4['werte'].get(a)
    if not v or (v.get('ew') or 0) < 3000: continue
    z = [float(x) for x in re.findall(r'-?\d+\.?\d*', pf)]; orte.append([round(lat1 - np.mean(z[1::2]) / sx, 3), round(lon0 + np.mean(z[0::2]) / (kk * sx), 3), v['ew']])
D['orte'] = orte
D.pop('preismodell', None)
print('Parks', len(D['parks']), 'Orte', len(orte))
json.dump(D, open(os.path.join(H, 'daten10.json'), 'w'), separators=(',', ':'))
print('Größe', os.path.getsize(os.path.join(H, 'daten10.json')) // 1024, 'KB')
