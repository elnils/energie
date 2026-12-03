"""Energie statt Wahlen: Windräder nach Alter, Größe, Land und Gemeinde; große Solarparks; Ladepunkte in Stadt und Land;
Spezifikationskurve für Solaranlagen. Mit python3 -I starten."""
import json, os, re, math, itertools, collections, datetime as dt
import numpy as np

HIER = os.path.dirname(os.path.abspath(__file__)); ROH = os.path.join(HIER, 'roh')
r1 = lambda v, n=1: None if v is None or (isinstance(v, float) and not math.isfinite(v)) else round(float(v), n)
HEUTE = dt.date.today(); out = {}
d4 = json.load(open(os.path.join(HIER, 'daten4.json'))); GW = d4['werte']; GN = d4['gem']
LAND = {'01': 'Schleswig-Holstein', '02': 'Hamburg', '03': 'Niedersachsen', '04': 'Bremen', '05': 'Nordrhein-Westfalen', '06': 'Hessen', '07': 'Rheinland-Pfalz', '08': 'Baden-Württemberg',
        '09': 'Bayern', '10': 'Saarland', '11': 'Berlin', '12': 'Brandenburg', '13': 'Mecklenburg-Vorpommern', '14': 'Sachsen', '15': 'Sachsen-Anhalt', '16': 'Thüringen'}
datum = lambda d: dt.date(1970, 1, 1) + dt.timedelta(milliseconds=int(re.findall(r'-?\d+', d)[0])) if d else None

# ── Windräder ──
wind = json.load(open(os.path.join(ROH, 'mastr_wind.json')))
W = []
for e in wind:
    d = datum(e.get('InbetriebnahmeDatum')); mw = (e.get('Nettonennleistung') or 0) / 1000; gs = str(e.get('Gemeindeschluessel') or '')
    if not d or mw <= 0: continue
    W.append({'j': d.year, 'mw': mw, 'g': gs if len(gs) == 8 else None, 'l': gs[:2] if len(gs) >= 2 else 'see', 'see': not gs})
jahre = list(range(1990, HEUTE.year + 1))
pj = collections.defaultdict(lambda: [0, 0.0])
for w in W:
    if w['j'] >= 1990: pj[w['j']][0] += 1; pj[w['j']][1] += w['mw']
alt = sum(1 for w in W if w['j'] <= HEUTE.year - 20)
out['wind_jahre'] = {'jahre': jahre, 'n': [pj[j][0] for j in jahre], 'mw': [r1(pj[j][1], 0) for j in jahre], 'avg': [r1(pj[j][1] / pj[j][0], 2) if pj[j][0] else None for j in jahre],
                     'vor1990': sum(1 for w in W if w['j'] < 1990), 'gesamt': len(W), 'gesamt_mw': r1(sum(w['mw'] for w in W), 0),
                     'alt20': alt, 'alt20_mw': r1(sum(w['mw'] for w in W if w['j'] <= HEUTE.year - 20), 0), 'grenze': HEUTE.year - 20,
                     'avg_neu': r1(np.mean([w['mw'] for w in W if w['j'] >= HEUTE.year - 2 and not w['see']]), 2)}
# Ausbau je Bundesland (heute noch laufende Anlagen, nach Baujahr aufsummiert)
lj = collections.defaultdict(lambda: collections.defaultdict(float))
for w in W:
    if w['l'] in LAND: lj[w['l']][max(1990, w['j'])] += w['mw']
out['wind_laender'] = {s: [r1(sum(lj[s][x] for x in jahre if x <= j) / 1000, 2) for j in jahre] for s in LAND if s in lj}
out['laender'] = LAND
# je Gemeinde
gm = collections.defaultdict(list)
for w in W:
    if w['g']: gm[w['g']].append(w)
G = {}
for a, ws in gm.items():
    if a not in GW: continue
    ew = GW[a]['ew'] or 1; mw = sum(w['mw'] for w in ws)
    G[a] = [len(ws), r1(mw, 1), r1(np.mean([w['j'] for w in ws]), 0), r1(sum(1 for w in ws if w['j'] <= HEUTE.year - 20) / len(ws) * 100, 0), r1(mw * 1000 / ew, 1)]
out['wind_gem'] = G
# rechnerisch selbstversorgt: Windstrom (MW × 1.900 h) gegen Haushaltsverbrauch (1,6 MWh je Einwohner)
selbst = [a for a, g in G.items() if g[1] * 1900 > (GW[a]['ew'] or 0) * 1.6]
top = sorted(G.items(), key=lambda x: -x[1][4])
out['wind_top'] = [[a, GN.get(a), *g, GW[a]['ew']] for a, g in top if GW[a]['ew'] >= 500][:25]
out['wind_selbst'] = {'n': len(selbst), 'ew': sum(GW[a]['ew'] for a in selbst), 'gem_mit': len(G), 'gem_alle': len(GW)}
print('Wind', out['wind_jahre']['gesamt'], out['wind_jahre']['alt20'], out['wind_jahre']['avg_neu'], 'selbst', out['wind_selbst'])

# ── Große Solarparks ab 10 MW ──
mg = json.load(open(os.path.join(ROH, 'mastr_gross.json')))
sp = collections.defaultdict(lambda: collections.defaultdict(float)); spn = collections.Counter()
BL = {v: k for k, v in LAND.items()}
for e in mg:
    if e.get('EnergietraegerName') != 'Solare Strahlungsenergie': continue
    d = datum(e.get('InbetriebnahmeDatum'))
    if not d: continue
    land = e.get('Bundesland') or '?'
    sp[d.year][land] += (e.get('Nettonennleistung') or 0) / 1000; spn[d.year] += 1
sj = sorted(j for j in sp if j >= 2005)
laender_sp = sorted({l for j in sj for l in sp[j]}, key=lambda l: -sum(sp[j][l] for j in sj))
out['solarparks'] = {'jahre': sj, 'laender': laender_sp, 'mw': {l: [r1(sp[j][l], 0) for j in sj] for l in laender_sp}, 'n': [spn[j] for j in sj]}
print('Solarparks', sum(spn.values()), laender_sp[:4])

# ── Ladepunkte in Stadt und Land ──
KANT = [0, 500, 1000, 2000, 5000, 10000, 20000, 50000, 100000, 1e9]; LBL = ['<500', '500–1 Tsd.', '1–2 Tsd.', '2–5 Tsd.', '5–10 Tsd.', '10–20 Tsd.', '20–50 Tsd.', '50–100 Tsd.', '>100 Tsd.']
lade = []
for i in range(len(KANT) - 1):
    for o in (0, 1):
        s = [(a, g) for a, g in GW.items() if (int(a[:2]) >= 11) == bool(o) and KANT[i] <= g['ew'] < KANT[i + 1] and g['ew']]
        ew = sum(g['ew'] for _, g in s); lp = sum(g['lp'] for _, g in s); kw = sum(g['lkw'] or 0 for _, g in s)
        lade.append({'l': LBL[i], 'o': o, 'n': len(s), 'lp': r1(lp / ew * 1000, 2) if ew else None, 'ohne': r1(sum(1 for _, g in s if not g['lp']) / len(s) * 100, 0) if s else None, 'kw': r1(kw / max(1, lp), 1)})
out['lade'] = lade

# ── Spezifikationskurve: Einkommen und Solaranlagen (Kreise) ──
d6 = json.load(open(os.path.join(HIER, 'daten6.json'))); K = d6['kreise']
KON = [('ost', 'Ost'), ('eigen', 'Eigenheime'), ('etq', 'Eigentum'), ('dichte', 'Dichte'), ('alter', 'Alter'), ('alo', 'Arbeitslosigkeit'), ('industrie', 'Industrie')]
spez = {}
for ziel, x in (('solar', 'eink'), ('wp', 'eink'), ('bev', 'eink')):
    R = [k for k in K.values() if all(k.get(v) is not None for v in [ziel, x] + [c for c, _ in KON])]
    z = lambda v: (lambda a: (a - a.mean()) / a.std())(np.array([k[v] for k in R], float))
    Y, X0, C = z(ziel), z(x), {c: z(c) for c, _ in KON}; L = []
    for m in range(1 << len(KON)):
        cs = [KON[i][0] for i in range(len(KON)) if m >> i & 1]
        Xm = np.column_stack([np.ones(len(Y)), X0] + [C[c] for c in cs]); b, *_ = np.linalg.lstsq(Xm, Y, rcond=None); res = Y - Xm @ b
        se = np.sqrt(np.diag(res @ res / (len(Y) - Xm.shape[1]) * np.linalg.pinv(Xm.T @ Xm)))
        L.append({'b': r1(b[1], 3), 'lo': r1(b[1] - 1.96 * se[1], 3), 'hi': r1(b[1] + 1.96 * se[1], 3), 'k': cs})
    spez[ziel] = sorted(L, key=lambda q: q['b'])
out['spez'] = {'kontrollen': KON, 'erg': spez}
print('Spez Solar', spez['solar'][0]['b'], spez['solar'][-1]['b'])
out['stand'] = HEUTE.isoformat()
json.dump(out, open(os.path.join(HIER, 'daten8.json'), 'w'), ensure_ascii=False, separators=(',', ':'))
print('Größe', os.path.getsize(os.path.join(HIER, 'daten8.json')) // 1024, 'KB')
