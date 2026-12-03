"""Wahlen auf Gemeindeebene (Bund 2025, Europa 2024, Landtag, Kommunal) und EU-weite Vergleiche. Mit python3 -I starten."""
import json, os, re, csv, math, collections, datetime as dt
import numpy as np, requests

HIER = os.path.dirname(os.path.abspath(__file__)); SP = HIER; W = os.path.join(SP, 'dl', 'wahl'); ROH = os.path.join(HIER, 'roh')
r1 = lambda v, n=1: None if v is None or (isinstance(v, float) and not math.isfinite(v)) else round(float(v), n)
out = {}
d4 = json.load(open(os.path.join(HIER, 'daten4.json'))); GW = d4['werte']; GN = d4['gem']
num = lambda s: float(s) if s not in ('', None) else 0.0


def wbz(datei, kopfstart, spalten, brief='5'):
    """Wahlbezirke zu Gemeinden; Briefwahl der Verbandsgemeinden nach Wahlberechtigten verteilt."""
    t = open(datei, encoding='utf-8-sig').read().splitlines()
    i0 = next(i for i, l in enumerate(t) if l.startswith(kopfstart)); rd = csv.reader(t[i0:], delimiter=';'); kopf = next(rd); ix = {k: i for i, k in enumerate(kopf)}
    lk = 'Regierungsbezirk' if 'Regierungsbezirk' in ix else 'Reg.-Bezirk'
    g = collections.defaultdict(lambda: collections.defaultdict(float)); vb = collections.defaultdict(lambda: collections.defaultdict(float)); vw = collections.defaultdict(lambda: collections.defaultdict(float))
    for r in rd:
        if len(r) < len(kopf) - 8 or not r[ix['Land']].strip(): continue
        ags = r[ix['Land']] + r[ix[lk]] + r[ix['Kreis']] + r[ix['Gemeinde']]; vg = r[ix['Land']] + r[ix[lk]] + r[ix['Kreis']] + '|' + r[ix['Verbandsgemeinde']]
        w = {k: sum(num(r[ix[c]]) for c in cs if c in ix) for k, cs in spalten.items()}
        if r[ix['Gemeinde']] == '000' and r[ix['Verbandsgemeinde']] != '0000' and r[ix['Bezirksart']] == brief:
            for k, v in w.items(): vb[vg][k] += v
        else:
            for k, v in w.items(): g[ags][k] += v
            if r[ix['Bezirksart']] == '0': vw[vg][ags] += w['wb']
    for vg, w in vb.items():
        s = sum(vw.get(vg, {}).values())
        for ags, wb in vw.get(vg, {}).items():
            for k, v in w.items(): g[ags][k] += v * wb / s if s else 0
    res = {}
    for ags, w in g.items():
        if w['gueltig'] < 30: continue
        res[ags] = {p: r1(w[p] / w['gueltig'] * 100, 2) for p in ('afd', 'gruene', 'union', 'spd', 'linke', 'bsw', 'fdp')}
        res[ags]['wbtlg'] = r1(w['waehler'] / w['wb'] * 100, 2) if w['wb'] else None
    return res


BTW = wbz(os.path.join(W, 'wbz', 'btw25_wbz_ergebnisse.csv'), 'Wahlkreis;', {'gueltig': ['Gültige - Zweitstimmen'], 'wb': ['Wahlberechtigte (A)'], 'waehler': ['Wählende (B)'],
          'afd': ['AfD - Zweitstimmen'], 'gruene': ['GRÜNE - Zweitstimmen'], 'union': ['CDU - Zweitstimmen', 'CSU - Zweitstimmen'], 'spd': ['SPD - Zweitstimmen'], 'linke': ['Die Linke - Zweitstimmen'], 'bsw': ['BSW - Zweitstimmen'], 'fdp': ['FDP - Zweitstimmen']})
EW = wbz(os.path.join(W, 'ew', 'Wbz_EW24_Ergebnisse.csv'), 'Land;', {'gueltig': ['gültig'], 'wb': ['Wahlberechtigte'], 'waehler': ['Wählende'],
         'afd': ['AfD'], 'gruene': ['GRÜNE'], 'union': ['CDU', 'CSU'], 'spd': ['SPD'], 'linke': ['DIE LINKE'], 'bsw': ['BSW'], 'fdp': ['FDP']})
print('Bund', len(BTW), 'Europa', len(EW))


def gerda(datei, nur_letzte=2):
    r = csv.DictReader(open(datei, encoding='utf-8'))
    jahre = collections.defaultdict(set); zeilen = []
    for row in r:
        jahre[row['state']].add(row['election_year']); zeilen.append(row)
    wahl = {s: sorted(j)[-nur_letzte:] for s, j in jahre.items()}
    res = collections.defaultdict(dict); laender = collections.defaultdict(lambda: collections.defaultdict(lambda: collections.defaultdict(float)))
    f = lambda row, k: float(row[k]) * 100 if row.get(k) not in (None, '', 'NA') else None
    for row in zeilen:
        s, y = row['state'], row['election_year']
        v = {p: f(row, k) for p, k in (('afd', 'afd'), ('gruene', 'gruene'), ('union', 'cdu_csu'), ('spd', 'spd'), ('linke', 'linke_pds'), ('bsw', 'bsw'), ('fdp', 'fdp'), ('fw', 'freie_wahler'), ('andere', 'other'))}
        v['wbtlg'] = f(row, 'turnout')
        gv = float(row['valid_votes']) if row.get('valid_votes') not in (None, '', 'NA') else 0
        for p, x in v.items():
            if x is not None and p != 'wbtlg': laender[s][y][p] += x * gv
        laender[s][y]['_g'] += gv
        if y in wahl[s]: res[y == wahl[s][-1] and 'neu' or 'alt'][row['ags']] = {**{p: r1(x, 2) for p, x in v.items()}, 'jahr': int(y), 'datum': row.get('election_date')}
    verlauf = {s: {y: {p: r1(v / d['_g'], 1) for p, v in d.items() if p != '_g'} for y, d in sorted(ys.items()) if d['_g'] and int(y) >= 1990} for s, ys in laender.items()}
    return res, verlauf, wahl


LTW, LTW_verlauf, LTW_jahre = gerda(os.path.join(W, 'state_harm_25.csv'))
KOM, KOM_verlauf, KOM_jahre = gerda(os.path.join(W, 'municipal_harm_25.csv'), 1)
print('Landtag neu', len(LTW['neu']), 'alt', len(LTW['alt']), 'Kommunal', len(KOM['neu']))

# Windräder je Gemeinde, mit Inbetriebnahme
wind = json.load(open(os.path.join(ROH, 'mastr_wind.json')))
wjahr = collections.defaultdict(list)
for e in wind:
    gs = str(e.get('Gemeindeschluessel') or ''); d = e.get('InbetriebnahmeDatum')
    if len(gs) == 8 and d:
        ms = int(re.findall(r'-?\d+', d)[0]); wjahr[gs].append((dt.date(1970, 1, 1) + dt.timedelta(milliseconds=ms), (e.get('Nettonennleistung') or 0) / 1000))

LAND = {'01': 'Schleswig-Holstein', '02': 'Hamburg', '03': 'Niedersachsen', '04': 'Bremen', '05': 'Nordrhein-Westfalen', '06': 'Hessen', '07': 'Rheinland-Pfalz', '08': 'Baden-Württemberg',
        '09': 'Bayern', '10': 'Saarland', '11': 'Berlin', '12': 'Brandenburg', '13': 'Mecklenburg-Vorpommern', '14': 'Sachsen', '15': 'Sachsen-Anhalt', '16': 'Thüringen'}
OST = {'11', '12', '13', '14', '15', '16'}
G = {}
for ags, n in GN.items():
    g = GW[ags]; e = {'n': n, 'ew': g['ew'], 'km2': g['km2'], 'wind': g['wind'], 'ost': int(ags[:2] in OST)}
    if ags in BTW: e['b'] = BTW[ags]
    if ags in EW: e['e'] = EW[ags]
    if ags in LTW['neu']: e['l'] = LTW['neu'][ags]
    if ags in LTW['alt']: e['la'] = LTW['alt'][ags]
    if ags in KOM['neu']: e['k'] = KOM['neu'][ags]
    G[ags] = e
PARTEIEN = ['afd', 'gruene', 'union', 'spd', 'linke', 'bsw', 'fdp', 'fw', 'andere', 'wbtlg']
kompakt = {}
for ags, e in G.items():
    z = [e['ew'], round(e['wind'], 1)]
    for w in ('b', 'e', 'l', 'k'):
        z.append([None if e.get(w, {}).get(p) is None else round(e[w][p], 1) for p in PARTEIEN] if w in e else None)
    kompakt[ags] = z
out['gem'] = kompakt; out['parteien'] = PARTEIEN
out['ltw_jahr_gem'] = {s: LTW_jahre[s][-1] for s in LTW_jahre}
out['ltw_jahre'] = {s: [int(y) for y in j] for s, j in LTW_jahre.items()}; out['kom_jahre'] = {s: [int(y) for y in j] for s, j in KOM_jahre.items()}
out['ltw_verlauf'] = LTW_verlauf; out['kom_verlauf'] = KOM_verlauf; out['laender'] = LAND


def innen(rows, yk, xs):
    """Regression innerhalb der Kreise (Kreismittel abgezogen)."""
    kreis = np.array([r['k'] for r in rows]); Y = np.array([r[yk] for r in rows], float); X = np.column_stack([[r[x] for r in rows] for x in xs]).astype(float)
    def dm(v):
        s = collections.defaultdict(float); c = collections.Counter()
        for k, x in zip(kreis, v): s[k] += x; c[k] += 1
        return v - np.array([s[k] / c[k] for k in kreis])
    Yd = dm(Y); Xd = np.column_stack([dm(X[:, j]) for j in range(X.shape[1])])
    b, *_ = np.linalg.lstsq(Xd, Yd, rcond=None); res = Yd - Xd @ b; n = len(Y); p = X.shape[1] + len(set(kreis))
    s2 = res @ res / max(1, n - p); se = np.sqrt(np.diag(s2 * np.linalg.pinv(Xd.T @ Xd)))
    return b, se


# ── 79) Wind-Effekt (innerhalb der Kreise) bei jeder Wahl ──
wald = []
def wahl_reihe(lbl, key, filt=None):
    for p in ('afd', 'gruene'):
        rows = [{'k': a[:5], 'y': G[a][key][p], 'hw': int(G[a]['wind'] > 0), 'd': math.log(max(1, G[a]['ew']) / G[a]['km2'])} for a in G if key in G[a] and G[a][key].get(p) is not None and (filt is None or filt(a))]
        if len(rows) < 200: continue
        b, se = innen(rows, 'y', ['hw', 'd'])
        wald.append({'wahl': lbl, 'p': p, 'b': r1(b[0], 2), 'se': r1(se[0], 2), 'n': len(rows)})
wahl_reihe('Bundestag 2025', 'b'); wahl_reihe('Europa 2024', 'e')
for s in sorted(LTW_jahre):
    if s in ('02', '04', '11'): continue
    wahl_reihe(f'Landtag {LAND[s]} {LTW_jahre[s][-1]}', 'l', lambda a, s=s: a[:2] == s)
for s in sorted(KOM_jahre):
    if s in ('02', '04', '11'): continue
    wahl_reihe(f'Kommunal {LAND[s]} {KOM_jahre[s][-1]}', 'k', lambda a, s=s: a[:2] == s)
out['wald'] = wald
print('Wald', len(wald), [w for w in wald if w['wahl'].startswith(('Bundes', 'Europa'))])

# ── 100) Neue Windräder zwischen zwei Landtagswahlen und Veränderung der AfD ──
rows = []
for a, g in G.items():
    if 'l' not in g or 'la' not in g or g['l'].get('afd') is None or g['la'].get('afd') is None: continue
    d0 = g['la'].get('datum'); d1 = g['l'].get('datum')
    try: d0, d1 = dt.date.fromisoformat(d0[:10]), dt.date.fromisoformat(d1[:10])
    except Exception: continue
    neu = sum(mw for d, mw in wjahr.get(a, []) if d0 < d <= d1)
    rows.append({'k': a[:5], 'a': a, 'dy': g['l']['afd'] - g['la']['afd'], 'neu': int(neu > 0), 'mw': neu, 'bestand': int(any(d <= d0 for d, _ in wjahr.get(a, []))), 'd': math.log(max(1, g['ew']) / g['km2'])})
b, se = innen(rows, 'dy', ['neu', 'bestand', 'd'])
stufen = []
for lbl, f in (('keine neuen', lambda r: r['mw'] == 0), ('bis 10 MW neu', lambda r: 0 < r['mw'] <= 10), ('10–30 MW', lambda r: 10 < r['mw'] <= 30), ('über 30 MW', lambda r: r['mw'] > 30)):
    s = [r for r in rows if f(r)]; stufen.append({'l': lbl, 'n': len(s), 'dy': r1(np.mean([r['dy'] for r in s]), 2) if s else None})
out['neuwind'] = {'b': r1(b[0], 2), 'se': r1(se[0], 2), 'n': len(rows), 'mit': sum(r['neu'] for r in rows), 'stufen': stufen}
print('Neue Windräder', out['neuwind'])

# ── 80) Gemeindegröße und Wahl ──
groesse = []
KANT = [0, 500, 1000, 2000, 5000, 10000, 20000, 50000, 100000, 1e9]; LBL = ['<500', '500–1 Tsd.', '1–2 Tsd.', '2–5 Tsd.', '5–10 Tsd.', '10–20 Tsd.', '20–50 Tsd.', '50–100 Tsd.', '>100 Tsd.']
for i in range(len(KANT) - 1):
    for o in (0, 1):
        s = [g for g in G.values() if 'b' in g and g['ost'] == o and KANT[i] <= g['ew'] < KANT[i + 1]]
        if len(s) < 5: groesse.append({'l': LBL[i], 'o': o, 'n': len(s)}); continue
        w = np.array([g['ew'] for g in s], float)
        groesse.append({'l': LBL[i], 'o': o, 'n': len(s), **{p: r1(np.average([g['b'][p] or 0 for g in s], weights=w), 1) for p in ('afd', 'gruene', 'union', 'spd', 'bsw', 'wbtlg')}})
out['groesse'] = groesse

# ── EU-weite Vergleiche (Eurostat) ──
ES = 'https://ec.europa.eu/eurostat/api/dissemination/statistics/1.0/data/'
EU27 = ['AT', 'BE', 'BG', 'CY', 'CZ', 'DE', 'DK', 'EE', 'EL', 'ES', 'FI', 'FR', 'HR', 'HU', 'IE', 'IT', 'LT', 'LU', 'LV', 'MT', 'NL', 'PL', 'PT', 'RO', 'SE', 'SI', 'SK']
S = requests.Session()


def es(ds, params, dims_key):
    try:
        r = S.get(ES + ds, params=params + [('geo', g) for g in EU27 + ['EU27_2020']], timeout=180).json()
        ids, size = r['id'], r['size']; inv = {d: {p: k for k, p in r['dimension'][d]['category']['index'].items()} for d in ids}
        res = collections.defaultdict(dict)
        for k, v in r['value'].items():
            k = int(k); pos = []
            for sz in reversed(size): pos.append(k % sz); k //= sz
            pos = dict(zip(ids, reversed(pos))); key = tuple(inv[d][pos[d]] for d in dims_key)
            res[key if len(key) > 1 else key[0]][inv['time'][pos['time']]] = v
        print('ok', ds, len(res)); return res
    except Exception as e:
        print('fehlt', ds, e); return {}


def jahresmittel(d):
    o = collections.defaultdict(list)
    for t, v in d.items(): o[t[:4]].append(v)
    return {y: sum(v) / len(v) for y, v in o.items()}


EU = {}
EU['ee_strom'] = es('nrg_ind_ren', [('nrg_bal', 'REN_ELC'), ('unit', 'PC'), ('sinceTimePeriod', '2010')], ['geo'])
EU['ee_ges'] = es('nrg_ind_ren', [('nrg_bal', 'REN'), ('unit', 'PC'), ('sinceTimePeriod', '2010')], ['geo'])
p204 = es('nrg_pc_204', [('nrg_cons', 'KWH2500-4999'), ('tax', 'I_TAX'), ('currency', 'EUR'), ('unit', 'KWH'), ('sinceTimePeriod', '2010')], ['geo'])
EU['strom_hh'] = {g: {y: v * 100 for y, v in jahresmittel(d).items()} for g, d in p204.items()}
p205 = es('nrg_pc_205', [('nrg_cons', 'MWH500-1999'), ('tax', 'X_VAT'), ('currency', 'EUR'), ('unit', 'KWH'), ('sinceTimePeriod', '2010')], ['geo'])
EU['strom_ind'] = {g: {y: v * 100 for y, v in jahresmittel(d).items()} for g, d in p205.items()}
p202 = es('nrg_pc_202', [('nrg_cons', 'GJ20-199'), ('tax', 'I_TAX'), ('currency', 'EUR'), ('unit', 'KWH'), ('sinceTimePeriod', '2010')], ['geo'])
EU['gas_hh'] = {g: {y: v * 100 for y, v in jahresmittel(d).items()} for g, d in p202.items()}
EU['abh'] = es('nrg_ind_id', [('siec', 'TOTAL'), ('sinceTimePeriod', '2010')], ['geo'])
EU['kalt'] = es('ilc_mdes01', [('hhcomp', 'TOTAL'), ('rskpovth', 'TOTAL'), ('unit', 'PC'), ('sinceTimePeriod', '2010')], ['geo'])
EU['thg'] = es('sdg_13_10', [('unit', 'T_HAB'), ('src_crf', 'TOTXMEMONIA'), ('sinceTimePeriod', '2010')], ['geo'])
if not EU['thg']: EU['thg'] = es('sdg_13_10', [('unit', 'T_HAB'), ('sinceTimePeriod', '2010')], ['geo'])
EU['bip'] = es('nama_10_pc', [('unit', 'CP_PPS_EU27_2020_HAB'), ('na_item', 'B1GQ'), ('sinceTimePeriod', '2010')], ['geo'])
EU['steuer'] = es('env_ac_tax', [('tax', 'NRG'), ('unit', 'PC_GDP'), ('sinceTimePeriod', '2010')], ['geo'])
EU['prod'] = es('sdg_07_30', [('unit', 'EUR_KGOE'), ('sinceTimePeriod', '2010')], ['geo'])
if not EU['prod']: EU['prod'] = es('sdg_07_30', [('sinceTimePeriod', '2010')], ['geo'])
bev = es('demo_pjan', [('sex', 'T'), ('age', 'TOTAL'), ('sinceTimePeriod', '2010')], ['geo']); EU['bev'] = bev
car = es('road_eqr_carpda', [('unit', 'NR'), ('mot_nrg', 'ELC'), ('sinceTimePeriod', '2013')], ['geo']); cart = es('road_eqr_carpda', [('unit', 'NR'), ('mot_nrg', 'TOTAL'), ('sinceTimePeriod', '2013')], ['geo'])
EU['bev_neu'] = {g: {y: car[g][y] / cart[g][y] * 100 for y in car[g] if cart.get(g, {}).get(y)} for g in car}
komp = es('nrg_pc_204_c', [('nrg_cons', 'KWH2500-4999'), ('currency', 'EUR'), ('sinceTimePeriod', '2019')] + [('nrg_prc', p) for p in ('NRG_SUP', 'NETC', 'TAX_FEE_LEV_CHRG', 'VAT', 'TAX_RNW', 'TAX_CAP', 'TAX_ENV')], ['geo', 'nrg_prc'])
EU['komp'] = {f'{g}|{c}': d for (g, c), d in komp.items()}
mix = es('nrg_bal_c', [('nrg_bal', 'GIC'), ('unit', 'KTOE'), ('lastTimePeriod', '1')] + [('siec', s) for s in ('C0000X0350-0370', 'P1000', 'S2000', 'O4000XBIO', 'G3000', 'N900H', 'RA000', 'E7000', 'W6100_6220', 'TOTAL')], ['geo', 'siec'])
EU['mix'] = {f'{g}|{s}': d for (g, s), d in mix.items()}
fc = es('nrg_bal_c', [('unit', 'KTOE'), ('siec', 'TOTAL'), ('lastTimePeriod', '1')] + [('nrg_bal', b) for b in ('FC_IND_E', 'FC_TRA_E', 'FC_OTH_HH_E', 'FC_OTH_CP_E')], ['geo', 'nrg_bal'])
EU['fc'] = {f'{g}|{b}': d for (g, b), d in fc.items()}
for k, v in EU.items():
    EU[k] = {g if isinstance(g, str) else '|'.join(g): {y: r1(x, 3) for y, x in d.items() if x is not None} for g, d in v.items()}
out['eu'] = EU
eu = json.load(open(os.path.normpath(os.path.join(os.path.dirname(os.path.abspath(__file__)), '..', '..')) + '/data/geo/europa.json'))
out['eugeo'] = {'w': float(eu['width']), 'h': float(eu['height']), 'd': {k: v['d'] for k, v in eu['shapes'].items()}}
out['stand'] = dt.date.today().isoformat()
json.dump(out, open(os.path.join(HIER, 'daten7.json'), 'w'), ensure_ascii=False, separators=(',', ':'))
print('Größe', os.path.getsize(os.path.join(HIER, 'daten7.json')) // 1024, 'KB')
