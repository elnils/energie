"""Politik, Gesellschaft und Energie: Kreis- und Gemeindedaten, Wahlen, Spezifikationskurve, Importe, Industrie.
Mit python3 -I starten."""
import json, os, re, csv, io, math, itertools, collections, datetime as dt
import numpy as np, requests

HIER = os.path.dirname(os.path.abspath(__file__)); SP = HIER; ROH = os.path.join(HIER, 'roh')
D = os.path.normpath(os.path.join(os.path.dirname(os.path.abspath(__file__)), '..', '..')) + '/data/'
lade = lambda f: json.load(open(D + f))
r1 = lambda v, n=1: None if v is None or (isinstance(v, float) and not math.isfinite(v)) else round(float(v), n)
out = {}

# ── Kreisdaten zusammenführen ──
vo = lade('vor_ort.json')['data']['kreise']; st = lade('kreise_struktur.json')['kreise']
ink = json.load(open(os.path.join(SP, 'inkar', 'kreise_alle.json'))); IW = ink['werte']
def inkar(k, ags):
    v = IW.get(k, {}).get(ags + '000')
    try: return float(v[1].replace('.', '').replace(',', '.')) if v and v[1] not in ('', None) else None
    except ValueError: return None
geo = lade('geo/kreise.json')
VAR = {  # id: (Bezeichnung, Einheit, Gruppe)
    'solar': ('Solaranlagen', 'je 1.000 Einw.', 'Energie'), 'speicher': ('Batteriespeicher', 'je 1.000 Einw.', 'Energie'), 'balkon': ('Balkonkraftwerke', 'je 1.000 Einw.', 'Energie'),
    'wind': ('Windleistung', 'MW je 100 km²', 'Energie'), 'lade': ('Ladepunkte', 'je 10.000 Einw.', 'Energie'), 'bev': ('E-Autos', '% der Pkw', 'Energie'),
    'wp': ('Wärmepumpen', '% der Wohnungen', 'Energie'), 'fw': ('Fernwärme', '% der Wohnungen', 'Energie'), 'gas': ('Gasheizung', '% der Wohnungen', 'Energie'), 'oel': ('Ölheizung', '% der Wohnungen', 'Energie'),
    'heizlast': ('Heizkosten-Belastung (Schätzung)', '% des Einkommens', 'Energie'),
    'afd': ('AfD', '% Zweitstimmen 2025', 'Wahl'), 'gruene': ('Grüne', '% Zweitstimmen 2025', 'Wahl'), 'cdu': ('CDU/CSU', '% Zweitstimmen 2025', 'Wahl'), 'spd': ('SPD', '% Zweitstimmen 2025', 'Wahl'),
    'linke': ('Die Linke', '% Zweitstimmen 2025', 'Wahl'), 'fdp': ('FDP', '% Zweitstimmen 2025', 'Wahl'), 'sonst': ('Sonstige (u. a. BSW)', '% Zweitstimmen 2025', 'Wahl'), 'wbtlg': ('Wahlbeteiligung', '%', 'Wahl'),
    'eink': ('Einkommen', '€ je Einw. und Monat', 'Gesellschaft'), 'alo': ('Arbeitslosenquote', '%', 'Gesellschaft'), 'alter': ('Durchschnittsalter', 'Jahre', 'Gesellschaft'),
    'ue65': ('Anteil 65 Jahre und älter', '%', 'Gesellschaft'), 'bevent': ('Bevölkerungsentwicklung 10 Jahre', '%', 'Gesellschaft'), 'abi': ('Schulabgänger mit Abitur', '%', 'Gesellschaft'),
    'akad': ('Beschäftigte mit Hochschulabschluss', '%', 'Gesellschaft'), 'dichte': ('Siedlungsdichte (log)', 'log Einw. je km²', 'Gesellschaft'), 'etq': ('Eigentümerquote', '%', 'Gesellschaft'),
    'eigen': ('Anteil Eigenheime', '% der Wohngebäude', 'Gesellschaft'), 'industrie': ('Industrieanteil der Wertschöpfung', '%', 'Gesellschaft'), 'ausl': ('Ausländeranteil', '%', 'Gesellschaft'),
    'ost': ('Ostdeutschland (ja = 1)', '0/1', 'Gesellschaft'),
}
OST = {'12', '13', '14', '15', '16', '11'}
K = {}
for nuts, k in vo.items():
    s = st.get(k['ags'], {}); a = k['ags']; ew = k['ew']
    if not ew or nuts not in geo['shapes']: continue
    wo = s.get('wo') or 0
    anteil = lambda f: (s.get(f) or 0) / wo * 100 if wo else None
    preis = {'wo_gas': 12, 'wo_oel': 11, 'wo_fw': 15, 'wo_wp': 32 / 3, 'wo_holz': 8, 'wo_strom': 32, 'wo_kohle': 12}
    summe = sum(s.get(f) or 0 for f in preis)
    ct = sum((s.get(f) or 0) * p for f, p in preis.items()) / summe if summe else None
    heiz = s.get('wofl') * 130 * ct / 100 / 12 / s['eink'] * 100 if ct and s.get('wofl') and s.get('eink') else None
    K[nuts] = {'n': re.sub(r', (Stadt|kreisfreie Stadt|Landeshauptstadt|Stadtkreis|Freie und Hansestadt|Wissenschaftsstadt)$', '', k['name']).replace('Freie Hansestadt ', ''), 'l': k['land'],
               'stadt': int('Kreisfreie Stadt' in (k.get('art') or '') or 'Stadtkreis' in (k.get('art') or '')), 'ew': ew,
               'solar': k['solar_n'] / ew * 1000 if k.get('z_solar') else None, 'speicher': k['speicher_n'] / ew * 1000 if k.get('z_speicher') else None,
               'balkon': k['balkon_n'] / ew * 1000 if k.get('z_balkon') else None, 'wind': (k.get('wind_mw') or 0) / k['km2'] * 100, 'lade': (k.get('lade_lp') or 0) / ew * 10000,
               'bev': k['bev'] / k['pkw'] * 100 if k.get('pkw') and k.get('bev') is not None else None, 'wp': anteil('wo_wp'), 'fw': anteil('wo_fw'), 'gas': anteil('wo_gas'), 'oel': anteil('wo_oel'), 'heizlast': heiz,
               'afd': inkar('a_AFD', a), 'gruene': inkar('a_GRÜNE', a), 'cdu': inkar('a_CDUCSU', a), 'spd': inkar('a_SPD', a), 'linke': inkar('a_LINKE', a), 'fdp': inkar('a_FDP', a), 'sonst': inkar('a_SONSTIGE', a), 'wbtlg': inkar('a_wbtlg', a),
               'eink': s.get('eink'), 'alo': inkar('q_alo', a), 'alter': inkar('m_bev_alter', a), 'ue65': inkar('a_bev65um', a), 'bevent': inkar('e10_bev', a), 'abi': inkar('a_schul_abi', a),
               'akad': inkar('a_svw_akadem', a), 'dichte': math.log(ew / k['km2']), 'etq': s.get('etq'), 'eigen': (s.get('geb_12') or 0) / s['geb'] * 100 if s.get('geb') else None,
               'industrie': inkar('a_bws_2sektor', a), 'ausl': inkar('a_ausl_bev', a), 'ost': int(a[:2] in OST)}
for k in K.values():
    for f in list(k):
        if isinstance(k[f], float): k[f] = r1(k[f], 3)
print('Kreise', len(K), 'mit AfD', sum(1 for k in K.values() if k['afd'] is not None))
out['vars'] = VAR; out['kreise'] = K
out['geo'] = {'w': geo['width'], 'h': geo['height'], 'd': {n: v['d'] for n, v in geo['shapes'].items()}, 'laender': geo.get('laender', '')}


def ols(y, X):
    b, *_ = np.linalg.lstsq(X, y, rcond=None); res = y - X @ b; n, p = X.shape
    s2 = res @ res / (n - p); se = np.sqrt(np.diag(s2 * np.linalg.pinv(X.T @ X))); r2 = 1 - res @ res / ((y - y.mean()) @ (y - y.mean()))
    return b, se, r2


# ── Spezifikationskurve: Windleistung und Wahlergebnis ──
KON = [('ost', 'Ost'), ('eink', 'Einkommen'), ('alo', 'Arbeitslosigkeit'), ('alter', 'Alter'), ('dichte', 'Dichte'), ('abi', 'Abitur'), ('industrie', 'Industrie')]
spez = {}
for ziel in ('afd', 'gruene'):
    R = [k for k in K.values() if all(k[v] is not None for v in [ziel, 'wind'] + [c for c, _ in KON])]
    z = lambda v: (lambda a: (a - a.mean()) / a.std())(np.array([k[v] for k in R], float))
    Y = z(ziel); W = z('wind'); C = {c: z(c) for c, _ in KON}
    L = []
    for m in range(1 << len(KON)):
        cs = [KON[i][0] for i in range(len(KON)) if m >> i & 1]
        X = np.column_stack([np.ones(len(Y)), W] + [C[c] for c in cs])
        b, se, r2 = ols(Y, X); L.append({'b': r1(b[1], 3), 'lo': r1(b[1] - 1.96 * se[1], 3), 'hi': r1(b[1] + 1.96 * se[1], 3), 'k': cs, 'r2': r1(r2, 2)})
    spez[ziel] = sorted(L, key=lambda x: x['b'])
out['spez'] = {'kontrollen': KON, 'erg': spez}
print('Spez AfD', spez['afd'][0]['b'], spez['afd'][-1]['b'], 'Grüne', spez['gruene'][0]['b'], spez['gruene'][-1]['b'])

# ── Gemeinden: Wahlbezirke zu Gemeinden, Windleistung, Vergleich innerhalb des Kreises ──
t = open(os.path.join(SP, 'dl', 'wahl', 'wbz', 'btw25_wbz_ergebnisse.csv'), encoding='utf-8-sig').read().splitlines()
i0 = next(i for i, l in enumerate(t) if l.startswith('Wahlkreis;')); rd = csv.reader(t[i0:], delimiter=';'); kopf = next(rd)
ix = {k: kopf.index(k) for k in kopf}
PART = {'afd': ['AfD - Zweitstimmen'], 'gruene': ['GRÜNE - Zweitstimmen'], 'union': ['CDU - Zweitstimmen', 'CSU - Zweitstimmen'], 'spd': ['SPD - Zweitstimmen'], 'linke': ['Die Linke - Zweitstimmen'], 'bsw': ['BSW - Zweitstimmen'], 'fdp': ['FDP - Zweitstimmen']}
gem = collections.defaultdict(lambda: collections.defaultdict(float)); vg_brief = collections.defaultdict(lambda: collections.defaultdict(float)); vg_wb = collections.defaultdict(lambda: collections.defaultdict(float))
num = lambda s: float(s) if s not in ('', None) else 0.0
for r in rd:
    if len(r) < len(kopf) - 5: continue
    ags = r[ix['Land']] + r[ix['Regierungsbezirk']] + r[ix['Kreis']] + r[ix['Gemeinde']]
    vg = r[ix['Land']] + r[ix['Regierungsbezirk']] + r[ix['Kreis']] + '|' + r[ix['Verbandsgemeinde']]
    werte = {'gueltig': num(r[ix['Gültige - Zweitstimmen']]), 'wb': num(r[ix['Wahlberechtigte (A)']]), 'waehler': num(r[ix['Wählende (B)']])}
    for p, cols in PART.items(): werte[p] = sum(num(r[ix[c]]) for c in cols if c in ix)
    if r[ix['Gemeinde']] == '000' and r[ix['Verbandsgemeinde']] != '0000' and r[ix['Bezirksart']] == '5':
        for k_, v in werte.items(): vg_brief[vg][k_] += v
    else:
        for k_, v in werte.items(): gem[ags][k_] += v
        if r[ix['Bezirksart']] == '0': vg_wb[vg][ags] += werte['wb']
# Briefwahl auf Ebene der Verbands-/Samtgemeinde nach Wahlberechtigten verteilen
for vg, w in vg_brief.items():
    teile = vg_wb.get(vg, {}); s = sum(teile.values())
    for ags, wb in teile.items():
        for k_, v in w.items(): gem[ags][k_] += v * wb / s if s else 0
d4 = json.load(open(os.path.join(HIER, 'daten4.json')))
GW = d4['werte']
G = []
for ags, w in gem.items():
    if ags not in GW or w['gueltig'] < 50: continue
    g = GW[ags]
    if not g.get('km2'): continue
    G.append({'a': ags, 'k': ags[:5], 'afd': w['afd'] / w['gueltig'] * 100, 'gruene': w['gruene'] / w['gueltig'] * 100, 'union': w['union'] / w['gueltig'] * 100, 'bsw': w['bsw'] / w['gueltig'] * 100,
              'wbtlg': w['waehler'] / w['wb'] * 100 if w['wb'] else None, 'wind': g['wind'] / g['km2'] * 10, 'hatwind': int(g['wind'] > 0), 'dichte': math.log(max(1, g['ew']) / g['km2']), 'ew': g['ew'], 'n': d4['gem'].get(ags)})
print('Gemeinden mit Wahl und Fläche', len(G))
KANTEN = [0, 0.001, 1, 3, 6, 12, 1e9]; KLBL = ['keine', 'bis 1', '1–3', '3–6', '6–12', 'über 12']
gem_erg = {}
for ziel in ('afd', 'gruene', 'union', 'bsw', 'wbtlg'):
    R = [g for g in G if g[ziel] is not None]
    y = np.array([g[ziel] for g in R]); kreis = np.array([g['k'] for g in R]); wnd = np.array([g['wind'] for g in R]); hw = np.array([g['hatwind'] for g in R], float); dch = np.array([g['dichte'] for g in R])
    # Mittelwert je Kreis abziehen (Vergleich nur innerhalb desselben Kreises)
    def dm(v):
        m = collections.defaultdict(list)
        for kk, x in zip(kreis, v): m[kk].append(x)
        mm = {kk: np.mean(x) for kk, x in m.items()}; return v - np.array([mm[kk] for kk in kreis])
    yd, hwd, dchd, wd = dm(y), dm(hw), dm(dch), dm(np.minimum(wnd, 30))
    b, se, _ = ols(yd, np.column_stack([hwd, dchd])); b2, se2, _ = ols(yd, np.column_stack([wd, dchd])); b0, se0, _ = ols(y, np.column_stack([np.ones(len(y)), hw, dch]))
    stufen = []
    for i in range(len(KANTEN) - 1):
        s = (wnd >= KANTEN[i]) & (wnd < KANTEN[i + 1]) if i else (wnd == 0)
        stufen.append({'l': KLBL[i], 'n': int(s.sum()), 'roh': r1(y[s].mean(), 2), 'inner': r1(yd[s].mean(), 2)})
    gem_erg[ziel] = {'hat': r1(b[0], 2), 'hat_se': r1(se[0], 2), 'je10': r1(b2[0] * 10, 2), 'je10_se': r1(se2[0] * 10, 2), 'roh_hat': r1(b0[1], 2), 'stufen': stufen, 'mittel': r1(np.average(y, weights=[g['ew'] for g in R]), 1), 'n': len(R)}
out['gemeinden'] = {'erg': gem_erg, 'n': len(G), 'mit_wind': sum(g['hatwind'] for g in G)}
print('Gemeinden AfD', {k: v for k, v in gem_erg['afd'].items() if k != 'stufen'})
print('Gemeinden Grüne', {k: v for k, v in gem_erg['gruene'].items() if k != 'stufen'})

# ── Wer trägt die Windräder? (Lorenz-Kurve über Kreise) ──
L = sorted([(k['wind'] * 1 / (k['ew'] / (vo[n]['km2'] * 100)) if k['ew'] else 0, k['ew'], vo[n].get('wind_mw') or 0, k) for n, k in K.items()], key=lambda x: x[2] / x[1])
cum_e = np.cumsum([x[1] for x in L]) / sum(x[1] for x in L); cum_w = np.cumsum([x[2] for x in L]) / sum(x[2] for x in L)
gini = 1 - 2 * np.trapezoid(np.r_[0, cum_w], np.r_[0, cum_e])
oben = sorted(L, key=lambda x: -x[2] / x[1]); n10 = int(len(oben) * .1)
anteil10 = sum(x[2] for x in oben[:n10]) / sum(x[2] for x in L) * 100; bev10 = sum(x[1] for x in oben[:n10]) / sum(x[1] for x in L) * 100
bl = collections.defaultdict(lambda: [0, 0])
for n, k in K.items(): bl[k['l']][0] += vo[n].get('wind_mw') or 0; bl[k['l']][1] += k['ew']
out['lorenz'] = {'x': [r1(v * 100, 2) for v in cum_e[::4]] + [100.0], 'y': [r1(v * 100, 2) for v in cum_w[::4]] + [100.0], 'gini': r1(gini, 2), 'top10_wind': r1(anteil10), 'top10_bev': r1(bev10),
                 'laender': sorted([[l, r1(v[0] / v[1] * 1000, 2)] for l, v in bl.items()], key=lambda x: -x[1])}
print('Lorenz', out['lorenz']['gini'], anteil10, bev10)

# ── Importe nach Freiheitsstatus der Lieferländer ──
FH = {  # Einstufung Freedom House, Freedom in the World 2025 (F = frei, PF = teilweise frei, NF = nicht frei)
    'NO': 'F', 'NL': 'F', 'BE': 'F', 'US': 'F', 'FR': 'F', 'UK': 'F', 'DK': 'F', 'PL': 'F', 'AU': 'F', 'CA': 'F', 'GY': 'F', 'ZA': 'F', 'SE': 'F', 'FI': 'F', 'ES': 'F', 'IT': 'F', 'AT': 'F', 'CZ': 'F',
    'CH': 'F', 'LT': 'F', 'LV': 'F', 'EE': 'F', 'IE': 'F', 'PT': 'F', 'BR': 'F', 'CL': 'F', 'TT': 'F', 'AR': 'F', 'LU': 'F', 'SK': 'F', 'SI': 'F', 'HR': 'F', 'RO': 'F', 'BG': 'F', 'EL': 'F', 'CY': 'F', 'MT': 'F', 'DE': 'F',
    'CO': 'PF', 'NG': 'PF', 'MX': 'PF', 'ID': 'PF', 'MZ': 'PF', 'UA': 'PF', 'TN': 'PF', 'HU': 'PF', 'MY': 'PF', 'EC': 'PF', 'GE': 'PF', 'RS': 'PF',
    'RU': 'NF', 'KZ': 'NF', 'LY': 'NF', 'IQ': 'NF', 'SA': 'NF', 'AZ': 'NF', 'DZ': 'NF', 'EG': 'NF', 'QA': 'NF', 'AE': 'NF', 'TR': 'NF', 'AO': 'NF', 'IR': 'NF', 'CM': 'NF', 'GA': 'NF', 'GQ': 'NF', 'VE': 'NF',
    'BY': 'NF', 'CN': 'NF', 'VN': 'NF', 'KW': 'NF', 'OM': 'NF', 'BH': 'NF', 'TM': 'NF', 'UZ': 'NF', 'CG': 'NF', 'TD': 'NF', 'SD': 'NF', 'SS': 'NF'}
SKIP = {'TOTAL', 'EU27_2020', 'EXT_EU27_2020', 'EU_V', 'NSP', 'EXT_EU', 'EUR_OTH', 'EFTA', 'AFR', 'AMR', 'ASI', 'EUR', 'OCE', 'NEU', 'NAFTA', 'OPEC', 'ME', 'UNK', 'EU28', 'EXT_EU28', 'EA19', 'EA20', 'EU27_2007', 'EXT_EU27_2007'}
ip = json.load(open(os.path.join(ROH, 'import_partner.json')))
frei = {}
for ds, siec in (('nrg_ti_gas', 'G3000'), ('nrg_ti_oil', 'O4100_TOT'), ('nrg_ti_sff', 'C0100')):
    tot, by = {}, collections.defaultdict(lambda: collections.defaultdict(float))
    for d_, v in ip[ds]:
        if d_['siec'] != siec or v is None: continue
        if d_['partner'] == 'TOTAL': tot[d_['time']] = v
        elif d_['partner'] not in SKIP: by[d_['time']][FH.get(d_['partner'], '?')] += v
    J = sorted(tot)
    frei[siec] = {'jahre': J, **{s: [r1(by[j][s] / tot[j] * 100) if tot[j] else None for j in J] for s in ('F', 'PF', 'NF', '?')},
                  'ohne': [r1(max(0, 100 - sum(by[j].values()) / tot[j] * 100)) if tot[j] else None for j in J]}
out['frei'] = frei
print('Frei', {k: (v['jahre'][0], v['NF'][0], v['NF'][-1]) for k, v in frei.items()})

# ── Energieintensive Industrie und Gaspreis ──
ES = 'https://ec.europa.eu/eurostat/api/dissemination/statistics/1.0/data/'
r = requests.get(ES + 'sts_inpr_m', params=[('geo', 'DE'), ('s_adj', 'SCA'), ('unit', 'I21'), ('sinceTimePeriod', '2015-01')] + [('nace_r2', n) for n in ('C', 'C20', 'C24', 'C17', 'C23', 'C29')], timeout=120).json()
ids, size = r['id'], r['size']; inv = {d_: {p: k for k, p in r['dimension'][d_]['category']['index'].items()} for d_ in ids}
ind = collections.defaultdict(dict)
for k, v in r['value'].items():
    k = int(k); pos = []
    for sz in reversed(size): pos.append(k % sz); k //= sz
    pos = dict(zip(ids, reversed(pos))); ind[inv['nace_r2'][pos['nace_r2']]][inv['time'][pos['time']]] = v
com = lade('commodities.json'); com = com.get('data', com); gm = collections.defaultdict(list)
for p in com['ttf_eu_proxy']['series']:
    if p['v']: gm[dt.datetime.utcfromtimestamp(p['ts']).strftime('%Y-%m')].append(p['v'])
monate = sorted(ind['C'])
basis = {n: np.mean([ind[n][m] for m in monate if m.startswith('2019') and m in ind[n]]) for n in ind}
out['industrie'] = {'monate': monate, 'reihen': {n: [r1(ind[n].get(m) / basis[n] * 100) if ind[n].get(m) else None for m in monate] for n in ind},
                    'gas': [r1(np.mean(gm[m])) if gm.get(m) else None for m in monate]}
print('Industrie', {n: out['industrie']['reihen'][n][-1] for n in ind})

# ── Strompreise, Steuern und Abgaben in Europa ──
ep = lade('eurostat_prices.json'); ep = ep.get('data', ep)
pr = ep['electricity_household']['by_tax']['incl_all_taxes']; tx = ep['electricity_household_tax_share_pct']['series_per_country']
laender = {}
for g, s in tx.items():
    if not s or g not in pr: continue
    per = s[-1]['period']; p = next((x['v'] for x in pr[g] if x['period'] == per), None)
    if p is None: continue
    laender[g] = {'steuer': r1(s[-1]['v']), 'preis': r1(p * 100, 1), 'periode': per, 'verlauf': [[x['period'], r1(x['v'])] for x in s]}
out['steuern'] = laender

out['stand'] = dt.date.today().isoformat()
json.dump(out, open(os.path.join(HIER, 'daten6.json'), 'w'), ensure_ascii=False, separators=(',', ':'))
print('Größe', os.path.getsize(os.path.join(HIER, 'daten6.json')) // 1024, 'KB')
