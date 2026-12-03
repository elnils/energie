import os
"""Rechnet die Daten für die Entwurfsseite „Ideen“ aus den lokalen Dashboard-Dateien."""
import json, math, bisect, datetime as dt
import numpy as np

D = os.path.normpath(os.path.join(os.path.dirname(os.path.abspath(__file__)), '..', '..')) + '/data/'
lade = lambda f: json.load(open(D + f))
out = {}

# ── Kreise ────────────────────────────────────────────────────────────────
vo = lade('vor_ort.json')['data']['kreise']
st = lade('kreise_struktur.json')['kreise']
geo = lade('geo/kreise.json')
K = []
for nuts, k in vo.items():
    s = st.get(k['ags'], {})
    if not s or not k.get('ew') or not s.get('wo') or not s.get('geb'):
        continue
    K.append({
        'nuts': nuts, 'name': k['name'].replace(', Stadt', '').replace(', kreisfreie Stadt', '').replace(', Landeshauptstadt', '').replace(', Stadtkreis', '').replace(', Freie und Hansestadt', '').replace('Freie Hansestadt ', ''),
        'land': k['land'], 'stadt': 'Kreisfreie Stadt' in (k.get('art') or '') or 'Stadtkreis' in (k.get('art') or ''),
        'ew': k['ew'], 'dichte': k['ew'] / k['km2'],
        'solar': (k.get('solar_n') or 0) / k['ew'] * 1000,
        'eigenheim': (s['geb_12'] or 0) / s['geb'] * 100,
        'eink': s.get('eink'), 'etq': s.get('etq'),
        'wp': (s['wo_wp'] or 0) / s['wo'] * 100, 'gas': (s['wo_gas'] or 0) / s['wo'] * 100, 'oel': (s['wo_oel'] or 0) / s['wo'] * 100,
        'fw': (s['wo_fw'] or 0) / s['wo'] * 100, 'holz': (s['wo_holz'] or 0) / s['wo'] * 100, 'strom': (s['wo_strom'] or 0) / s['wo'] * 100,
        'kohle': (s['wo_kohle'] or 0) / s['wo'] * 100,
        'alt': (s['wo_alt'] or 0) / s['wo_bj'] * 100, 'neu': (s['wo_neu'] or 0) / s['wo_bj'] * 100, 'wofl': s.get('wofl'),
        'bev': (k.get('bev') or 0) / k['pkw'] * 100 if k.get('pkw') else None,
    })
K = [k for k in K if k['eink'] and k['etq'] and k['wofl']]
from collections import Counter
dup = Counter(k['name'] for k in K)
for k in K:
    if dup[k['name']] > 1 and not k['stadt']:
        k['name'] += ' (Kreis)'


def ols(y, X, namen):
    """OLS mit standardisierten Variablen: Koeffizienten, 95-%-Intervalle, R², Vorhersage."""
    Xs = (X - X.mean(0)) / X.std(0)
    ys = (y - y.mean()) / y.std()
    A = np.column_stack([np.ones(len(ys)), Xs])
    b, *_ = np.linalg.lstsq(A, ys, rcond=None)
    res = ys - A @ b
    n, p = A.shape
    s2 = res @ res / (n - p)
    se = np.sqrt(np.diag(s2 * np.linalg.inv(A.T @ A)))
    r2 = 1 - (res @ res) / (ys @ ys)
    # Vorhersage in Originaleinheiten
    vorher = (A @ b) * y.std() + y.mean()
    return {'koef': [{'name': namen[i], 'b': round(b[i + 1], 3), 'lo': round(b[i + 1] - 1.96 * se[i + 1], 3), 'hi': round(b[i + 1] + 1.96 * se[i + 1], 3)} for i in range(len(namen))],
            'r2': round(r2, 3), 'n': n}, vorher


# 1) Streudiagramm Eigenheime -> Solaranlagen
x = np.array([k['eigenheim'] for k in K]); y = np.array([k['solar'] for k in K])
m, c = np.polyfit(x, y, 1); r = np.corrcoef(x, y)[0, 1]
out['streu'] = {'punkte': [{'n': k['name'], 'x': round(k['eigenheim'], 1), 'y': round(k['solar'], 1), 's': k['stadt']} for k in K],
                'm': round(m, 3), 'c': round(c, 2), 'r2': round(r * r, 3)}

# 2) Mehrfachregression Solar -> Abweichungskarte
X = np.column_stack([[k['eigenheim'] for k in K], [k['eink'] for k in K], [k['etq'] for k in K], [math.log(k['dichte']) for k in K]])
ylog = np.log(np.maximum(y, 0.5))
mod, vorlog = ols(ylog, X, ['Anteil Eigenheime', 'Einkommen', 'Eigentümerquote', 'Siedlungsdichte (log)'])
vor = np.exp(vorlog)
abw = (y / vor - 1) * 100                      # logarithmisches Modell: Abweichung als Faktor
out['karte'] = {'modell': mod, 'kreise': {k['nuts']: {'n': k['name'], 'ist': round(k['solar'], 1), 'erw': round(vor[i], 1), 'abw': round(abw[i], 1)} for i, k in enumerate(K)},
                'geo': {'w': geo['width'], 'h': geo['height'], 'd': {n: v['d'] for n, v in geo['shapes'].items()}, 'laender': geo.get('laender', '')}}

# 3) Was erklärt den Wärmepumpenanteil?
y2 = np.array([k['wp'] for k in K])
X2 = np.column_stack([[k['eigenheim'] for k in K], [k['neu'] for k in K], [k['eink'] for k in K], [k['etq'] for k in K], [k['gas'] for k in K], [math.log(k['dichte']) for k in K]])
mod2, _ = ols(y2, X2, ['Anteil Eigenheime', 'Neubau ab 2010', 'Einkommen', 'Eigentümerquote', 'Gasheizungen (Anteil)', 'Siedlungsdichte (log)'])
out['koef'] = mod2

# 4) Rakete und Feder: Diesel gegen Rohöl in €/l (Wochenwerte)
diesel = lade('makro.json')['data']['series']['de_fuel_diesel']['series']
brent = lade('fred_energy.json')['data']['DCOILBRENTEU']['series']
fx = lade('fx.json')['data']['lang']
fxd = dict(zip(fx['daten'], fx['kurse']['USD']))
bd = [(p['date'], p['v']) for p in brent if p['v']]
bdat = [d for d, _ in bd]
woche = []
for p in diesel:
    if p['date'] < '2020-02-01':
        continue
    end = p['date']; start = (dt.date.fromisoformat(end) - dt.timedelta(days=7)).isoformat()
    i0, i1 = bisect.bisect_left(bdat, start), bisect.bisect_left(bdat, end)
    w = [v / fxd[d] / 158.987 for d, v in bd[i0:i1] if d in fxd]
    if w:
        woche.append((end, p['v'], sum(w) / len(w)))
d = np.array([w[1] for w in woche]); c_ = np.array([w[2] for w in woche])
dd, dc = np.diff(d), np.diff(c_)
L = 6
rows, ys = [], []
for t in range(L, len(dd)):
    up = [max(dc[t - k], 0) for k in range(L + 1)]; dn = [min(dc[t - k], 0) for k in range(L + 1)]
    rows.append([1] + up + dn); ys.append(dd[t])
A = np.array(rows); b, *_ = np.linalg.lstsq(A, np.array(ys), rcond=None)
out['rakete'] = {'auf': [round(v, 3) for v in np.cumsum(b[1:L + 2])], 'ab': [round(v, 3) for v in np.cumsum(b[L + 2:])], 'wochen': len(ys),
                 'von': woche[0][0], 'bis': woche[-1][0]}

# 5) Gasverbrauch Haushalte gegen Temperatur
B = lade('bnetza_gas.json')['data']['datasets']
verb, temp = B['bnetza_c870322']['series'], B['bnetza_c870332']['series']
grp = {'2018–2021': ('Durchschnittlicher Gasverbrauch 2018-2021', '2018-2021'), '2024': ('2024', '2024'), '2025': ('2025', '2025'), '2026': ('2026', '2026')}
gas = {}
for g, (kv, kt) in grp.items():
    T = dict(verb.get(kv) and temp.get(kt) and [(w, v) for w, v in temp[kt] if v is not None] or [])
    pts = [{'x': T[w], 'y': v, 'kw': int(w)} for w, v in verb.get(kv, []) if v is not None and w in T]
    kalt = [p for p in pts if p['x'] < 15]
    m_, c2 = np.polyfit([p['x'] for p in kalt], [p['y'] for p in kalt], 1) if len(kalt) > 5 else (None, None)
    gas[g] = {'punkte': pts, 'm': m_ and round(m_, 2), 'c': c2 and round(c2, 1)}
ref = gas['2018–2021']
for g in ('2024', '2025', '2026'):
    # Verbrauch bei 5 °C gegenüber 2018–21
    if gas[g]['m'] is not None:
        gas[g]['bei5'] = round(((gas[g]['m'] * 5 + gas[g]['c']) / (ref['m'] * 5 + ref['c']) - 1) * 100, 1)
out['gas'] = gas

# 6) Länder: Erneuerbare gegen Strompreis (2025)
laender = []
for iso, name in [('AT', 'Österreich'), ('BE', 'Belgien'), ('CH', 'Schweiz'), ('CZ', 'Tschechien'), ('DK', 'Dänemark'), ('ES', 'Spanien'), ('FR', 'Frankreich'),
                  ('IT', 'Italien'), ('NL', 'Niederlande'), ('NO', 'Norwegen'), ('PL', 'Polen'), ('SE', 'Schweden')]:
    j = lade(f'laender/{iso.lower()}_jahre.json')['data']
    y25 = next((y for y in j['years'] if y['year'] == 2025), None)
    if y25 and y25.get('spot_avg') and y25.get('ren_share_load'):
        laender.append({'iso': iso, 'n': name, 'ee': y25['ren_share_load'], 'p': y25['spot_avg'], 'last': y25['load_twh']})
de = next(y for y in lade('kennzahlen.json')['data']['years'] if y['year'] == 2025)
laender.append({'iso': 'DE', 'n': 'Deutschland', 'ee': de['ren_share_load'], 'p': de['spot_avg'], 'last': de['load_twh']})
xe, yp = np.array([l['ee'] for l in laender]), np.array([l['p'] for l in laender])
m3, c3 = np.polyfit(xe, yp, 1)
out['laender'] = {'punkte': laender, 'm': round(m3, 3), 'c': round(c3, 2), 'r': round(np.corrcoef(xe, yp)[0, 1], 2)}

# 7) Vergleichsländer: Energiepreise für Verbraucher (HICP Energie, % zum Vorjahr)
import requests
E = 'https://ec.europa.eu/eurostat/api/dissemination/statistics/1.0/data/prc_hicp_minr'
r = requests.get(E, params=[('geo', g) for g in ['DE', 'FR', 'ES', 'EU27_2020']] + [('coicop18', 'NRG'), ('unit', 'RCH_A'), ('sinceTimePeriod', '2021-01')], timeout=90).json()
ids, size = r['id'], r['size']
inv = {dim: {p: k for k, p in r['dimension'][dim]['category']['index'].items()} for dim in ids}
reihen = {}
for k, v in r['value'].items():
    k = int(k); pos = []
    for sz in reversed(size):
        pos.append(k % sz); k //= sz
    pos = dict(zip(ids, reversed(pos)))
    reihen.setdefault(inv['geo'][pos['geo']], {})[inv['time'][pos['time']]] = v
monate = sorted(set().union(*[set(v) for v in reihen.values()]))
out['vgl'] = {'monate': monate, 'reihen': {g: [reihen[g].get(m) for m in monate] for g in ['DE', 'FR', 'ES', 'EU27_2020']}}

# 8) Belastung durch Heizkosten je Kreis (Schätzung; Preise werden im Browser per Regler gesetzt)
out['heiz'] = {k['nuts']: {'n': k['name'], 'wofl': k['wofl'], 'eink': k['eink'], 'gas': k['gas'], 'oel': k['oel'], 'fw': k['fw'], 'wp': k['wp'],
                           'holz': k['holz'], 'strom': k['strom'], 'kohle': k['kohle']} for k in K}

json.dump(out, open(os.path.join(os.path.dirname(os.path.abspath(__file__)), 'daten.json'), 'w'), ensure_ascii=False, separators=(',', ':'))
print('Kreise', len(K), 'Solar R2', out['streu']['r2'], 'Modell R2', mod['r2'], 'WP R2', mod2['r2'])
print('Rakete', out['rakete']['auf'][:4], out['rakete']['ab'][:4], out['rakete']['wochen'])
print('Gas bei 5°C', {g: gas[g].get('bei5') for g in gas})
print('Länder r', out['laender']['r'], [(l['iso'], l['ee'], l['p']) for l in laender])
print('vgl', monate[-1], {g: v[-1] for g, v in out['vgl']['reihen'].items()})
