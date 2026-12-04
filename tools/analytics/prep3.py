"""Daten für die Analytics-Entwürfe: Rohstoffe & Abhängigkeit, Wasserstoff, Unternehmen.
Quellen: Eurostat (API), Kraftwerksliste der Bundesnetzagentur (CSV), European Hydrogen Observatory (xlsx),
Stundendaten aus hol_stunden.py, Dashboard-Dateien. Mit python3 -I starten."""
import json, os, re, csv, io, glob, math, collections, datetime as dt
import numpy as np, requests, openpyxl

HIER = os.path.dirname(os.path.abspath(__file__))
DL = os.path.join(HIER, 'dl')
ROH = os.path.join(HIER, 'roh')
D = os.path.normpath(os.path.join(os.path.dirname(os.path.abspath(__file__)), '..', '..')) + '/data/'
lade = lambda f: json.load(open(D + f))
r1 = lambda v, n=1: None if v is None or (isinstance(v, float) and not math.isfinite(v)) else round(float(v), n)
out = {}
S = requests.Session()
ES = 'https://ec.europa.eu/eurostat/api/dissemination/statistics/1.0/data/'


def eurostat(ds, params):
    r = S.get(ES + ds, params=params, timeout=180).json()
    ids, size = r['id'], r['size']
    inv = {d: {p: k for k, p in r['dimension'][d]['category']['index'].items()} for d in ids}
    res = []
    for k, v in r['value'].items():
        k = int(k); pos = []
        for sz in reversed(size):
            pos.append(k % sz); k //= sz
        pos = dict(zip(ids, reversed(pos)))
        res.append(({d: inv[d][pos[d]] for d in ids}, v))
    return res


# ── Energiebilanz: Förderung, Import, Export, Verbrauch je Träger (DE, EU) ──
TRAEGER = [('C0220', 'Braunkohle'), ('C0100', 'Steinkohle'), ('O4100_TOT', 'Rohöl'), ('G3000', 'Erdgas'), ('N900H', 'Kernenergie'), ('RA000', 'Erneuerbare')]
res = eurostat('nrg_bal_c', [('geo', 'DE'), ('geo', 'EU27_2020'), ('unit', 'GWH'), ('sinceTimePeriod', '1990')]
               + [('siec', s) for s, _ in TRAEGER] + [('siec', 'TOTAL'), ('siec', 'O4000XBIO'), ('siec', 'C0110'), ('siec', 'C0121'), ('siec', 'C0129')] + [('nrg_bal', b) for b in ('PPRD', 'IMP', 'EXP', 'GIC')])
bil = collections.defaultdict(dict)
for d, v in res:
    bil[f"{d['geo']}|{d['siec']}|{d['nrg_bal']}"][d['time']] = round(v / 1000, 1)       # TWh
out['bilanz'] = {'traeger': TRAEGER, 'werte': bil}
print('Bilanz', max(max(v) for v in bil.values()))

# Förderung in Europa je Land (letztes Jahr)
GEOS = ['AT', 'BE', 'BG', 'CY', 'CZ', 'DE', 'DK', 'EE', 'EL', 'ES', 'FI', 'FR', 'HR', 'HU', 'IE', 'IT', 'LT', 'LU', 'LV', 'MT', 'NL', 'PL', 'PT', 'RO', 'SE', 'SI', 'SK', 'NO', 'UK']
res = eurostat('nrg_bal_c', [('unit', 'GWH'), ('nrg_bal', 'PPRD'), ('lastTimePeriod', '3')] + [('geo', g) for g in GEOS]
               + [('siec', s) for s in ('G3000', 'O4100_TOT', 'C0000X0350-0370', 'N900H', 'RA000')])
foe = collections.defaultdict(dict)
for d, v in res:
    foe[d['time']].setdefault(d['geo'], {})[d['siec']] = round(v / 1000, 1)
jahr_f = max(t for t in foe if sum(1 for g in foe[t].values() if g) > 20)
out['foerderung_eu'] = {'jahr': jahr_f, 'werte': foe[jahr_f]}

# Importabhängigkeit
res = eurostat('nrg_ind_id', [('sinceTimePeriod', '2000')] + [('geo', g) for g in ['DE', 'EU27_2020', 'FR', 'IT', 'ES', 'PL', 'NL', 'AT', 'DK']]
               + [('siec', s) for s in ('TOTAL', 'G3000', 'O4000XBIO', 'C0000X0350-0370')])
ab = collections.defaultdict(dict)
for d, v in res:
    ab[f"{d['geo']}|{d['siec']}"][d['time']] = round(v, 1)
out['abh'] = ab

# Importe nach Herkunftsland
PART_SKIP = {'TOTAL', 'EU27_2020', 'EXT_EU27_2020', 'EU_V', 'NSP', 'EXT_EU', 'EUR_OTH', 'EFTA', 'AFR', 'AMR', 'ASI', 'EUR', 'OCE', 'NEU', 'NAFTA', 'OPEC', 'ME', 'UNK', 'EU28', 'EXT_EU28', 'EA19', 'EA20'}
herk = {}
for ds, siec, unit in [('nrg_ti_gas', 'G3000', 'TJ_GCV'), ('nrg_ti_oil', 'O4100_TOT', 'THS_T'), ('nrg_ti_sff', 'C0100', 'THS_T')]:
    res = eurostat(ds, [('geo', 'DE'), ('siec', siec), ('unit', unit), ('sinceTimePeriod', '2005')])
    t = collections.defaultdict(dict); tot = {}
    for d, v in res:
        if d['partner'] == 'TOTAL': tot[d['time']] = v
        elif d['partner'] not in PART_SKIP and v: t[d['partner']][d['time']] = v
    jahre = sorted(tot)
    # die wichtigsten Länder über alle Jahre
    summe = {p: sum(x.values()) for p, x in t.items()}
    top = sorted(summe, key=lambda p: -summe[p])[:7]
    if 'RU' not in top and 'RU' in t: top = top[:6] + ['RU']
    reihen = {p: [r1((t[p].get(j) or 0) / tot[j] * 100) if tot.get(j) else None for j in jahre] for p in top}
    reihen['REST'] = [r1(100 - sum(reihen[p][i] or 0 for p in top)) for i in range(len(jahre))]
    # Anteil ohne Herkunftsangabe (vertraulich) gesondert
    herk[siec] = {'jahre': jahre, 'reihen': reihen, 'menge': [r1(tot[j] / (3.6 if unit == 'TJ_GCV' else 1) / (1000 if unit == 'TJ_GCV' else 1), 0) for j in jahre],
                  'einheit': 'TWh (Brennwert)' if unit == 'TJ_GCV' else 'Tsd. t'}
# LNG in die EU nach Herkunft (Monatswerte, zu Jahren summiert). Russisches LNG kommt in Deutschland über
# Terminals in Belgien, den Niederlanden und Frankreich an und steht in der deutschen Statistik unter diesen Ländern.
def lng_eu(res, PART_SKIP, r1):
    t = collections.defaultdict(lambda: collections.defaultdict(float)); tot = collections.defaultdict(float); mon = collections.defaultdict(set)
    for d, v in res:
        j = d['time'][:4]
        if d['partner'] == 'TOTAL': tot[j] += v or 0; mon[j].add(d['time'])
        elif d['partner'] not in PART_SKIP and v: t[d['partner']][j] += v
    jahre = sorted(j for j in tot if tot[j])
    summe = {p: sum(x.values()) for p, x in t.items()}
    top = sorted(summe, key=lambda p: -summe[p])[:7]
    if 'RU' not in top and 'RU' in t: top = top[:6] + ['RU']
    reihen = {p: [r1(t[p].get(j, 0) / tot[j] * 100) for j in jahre] for p in top}
    reihen['REST'] = [r1(100 - sum(reihen[p][i] or 0 for p in top)) for i in range(len(jahre))]
    letzt = max(mon[jahre[-1]]); teil = len(mon[jahre[-1]]) < 12
    return {'jahre': [j + ('*' if teil and j == jahre[-1] else '') for j in jahre], 'reihen': reihen,
            'menge': [r1(tot[j] / 3600, 0) for j in jahre], 'einheit': 'TWh (Brennwert)',
            'bis': letzt if teil else None, 'ru_twh': [r1(t['RU'].get(j, 0) / 3600, 0) for j in jahre]}
res = eurostat('nrg_ti_gasm', [('geo', 'EU27_2020'), ('siec', 'G3200'), ('unit', 'TJ_GCV'), ('sinceTimePeriod', '2021-01')])
herk['LNG_EU'] = lng_eu(res, PART_SKIP, r1)
out['herkunft'] = herk
print('Herkunft', {k: v['jahre'][-1] for k, v in herk.items()})

# ── Rohstoffpreise (Monatsmittel, Index 2019 = 100) ──
com = lade('commodities.json'); com = com.get('data', com)
preise = {}
for k, n in [('brent_crude', 'Rohöl (Brent)'), ('ttf_eu_proxy', 'Erdgas (TTF)'), ('coal_atw', 'Steinkohle (API2)')]:
    m = collections.defaultdict(list)
    for p in com[k]['series']:
        if p['v']: m[dt.datetime.utcfromtimestamp(p['ts']).strftime('%Y-%m')].append(p['v'])
    mm = {k2: sum(v) / len(v) for k2, v in m.items() if k2 >= '2018-01'}
    basis = np.mean([v for k2, v in mm.items() if k2.startswith('2019')])
    preise[k] = {'n': n, 'einheit': com[k]['unit'], 'monate': sorted(mm), 'index': [r1(mm[x] / basis * 100) for x in sorted(mm)], 'wert': [r1(mm[x], 1) for x in sorted(mm)]}
out['preise'] = preise

# ── Wasserstoff (European Hydrogen Observatory) ──
H2 = os.path.join(DL, 'h2')


def blatt(f, name=None):
    wb = openpyxl.load_workbook(os.path.join(H2, f), read_only=True, data_only=True)
    ws = wb[name] if name else wb.worksheets[0]
    z = [r for r in ws.iter_rows(values_only=True) if r and any(c is not None for c in r)]
    kopf = [c.strip() if isinstance(c, str) else c for c in z[0]]
    return [dict(zip(kopf, r)) for r in z[1:]]


f_ = lambda v: float(v) if isinstance(v, (int, float)) or (isinstance(v, str) and re.match(r'^-?[\d.]+$', v)) else 0.0
kap = collections.defaultdict(lambda: collections.defaultdict(float))
for r in blatt('Hydrogen_production_capacity_2025.xlsx', 'Aggregated data'):
    kap[r['Country']][r['Process type']] += f_(r['Production capacity T/year'])
bed = collections.defaultdict(lambda: collections.defaultdict(float))
for r in blatt('Hydrogen_demand_2025.xlsx', 'Annual consumption aggregated'):
    bed[r['Country']][r['End-use']] += f_(r['Total consumption'])
kost = collections.defaultdict(dict)
for r in blatt('Hydrogen_production_costs_2025.xlsx'):
    kost[r['Country']].setdefault(r['Technology'], {})[r['Cost']] = r1(f_(r['Value (€/kg)']), 2)
proj = collections.defaultdict(lambda: collections.defaultdict(float)); proj_liste = []
for r in blatt('Hydrogen_production_and_consumption_projects_Sep2026.xlsx'):
    mw = f_(r.get('Production capacity MW/MWel'))
    if 'lectrolysis' in str(r.get('Production process')):
        proj[r['Country']][r['Project stage']] += mw
        if r['Country'] == 'Germany' and mw >= 5:
            proj_liste.append({'n': (r['Name'] or '').strip(), 'ort': r['City'], 'mw': r1(mw), 'start': r['Start year'], 'stufe': r['Project stage'], 'nutzung': r['End-use']})
handel_h2 = [{'von': r['Export Country'], 'nach': r['Import Country'], 't': r1(f_(r['Value in Tonnes']), 0)} for r in blatt('Hydrogen_trade_2025.xlsx') if f_(r['Value in Tonnes']) > 0]
out['h2'] = {'kap': {k: dict(v) for k, v in kap.items()}, 'bedarf': {k: dict(v) for k, v in bed.items()}, 'kosten': kost,
             'projekte': {k: dict(v) for k, v in proj.items()}, 'projekte_de': sorted(proj_liste, key=lambda x: -x['mw'])[:14], 'handel': handel_h2, 'jahr': 2025}

# ── Stundendaten: CO2 je kWh und Wasserstoff-Rechner ──
FAKTOR = {'braun': 1.15, 'stein': 0.85, 'gas': 0.40, 'oel': 0.45}      # t CO2 je MWh Strom (Näherung)
H = {}
for f in sorted(glob.glob(os.path.join(ROH, 'de_*.npz'))):
    y = int(re.findall(r'(\d{4})', f)[-1]); z = np.load(f); H[y] = {k: z[k] for k in z.files}
Q = ['braun', 'stein', 'gas', 'kern', 'oel', 'bio', 'wasser', 'wind_an', 'wind_see', 'solar']
co2, rechner = {}, {}
for y, h in H.items():
    erz = sum(np.nan_to_num(h[k]) for k in Q)
    em = sum(np.nan_to_num(h[k]) * FAKTOR.get(k, 0) for k in Q)
    g = np.where(erz > 1000, em / np.where(erz > 0, erz, 1) * 1000, np.nan)     # g CO2 je kWh
    n = len(g) // 24
    co2[y] = {'tage': [[None if not np.isfinite(v) else int(round(v)) for v in row] for row in g[:n * 24].reshape(n, 24)],
              'mittel': r1(np.nansum(em) / np.nansum(erz) * 1000, 0)}
    p = h['preis']; ok = np.isfinite(p) & np.isfinite(g)
    reihenf = np.argsort(p[ok]); ps, gs = p[ok][reihenf], g[ok][reihenf]
    cp, cg = np.cumsum(ps), np.cumsum(gs); N = np.arange(1, len(ps) + 1)
    stuetz = list(range(250, len(ps) + 1, 250)) + [len(ps)]
    rechner[y] = {'h': stuetz, 'preis': [r1(cp[i - 1] / i, 1) for i in stuetz], 'co2': [r1(cg[i - 1] / i, 0) for i in stuetz], 'stunden': int(len(ps))}
out['co2'] = co2
out['h2rechner'] = rechner
print('CO2 Mittel', {y: v['mittel'] for y, v in co2.items()})

# ── Kraftwerksliste: Betreiber, Kohleblöcke, Zeitreise ──
t = open(os.path.join(DL, 'kwl.csv'), encoding='latin1').read()
stand = re.search(r'Datenstand: ([\d.]+)', t).group(1)
rows = list(csv.DictReader(io.StringIO(t[t.index('EinheitMastrNummer'):]), delimiter=';'))
zahl = lambda s: float((s or '0').replace('.', '').replace(',', '.') or 0)
GRUPPE = [(r'^RWE|Kraftwerk Westfalen|RWE ', 'RWE'), (r'Lausitz Energie|LEAG', 'LEAG'), (r'EnBW|Neckarwerke', 'EnBW'), (r'^Uniper', 'Uniper'),
          (r'Vattenfall', 'Vattenfall'), (r'STEAG|Iqony', 'Steag/Iqony'), (r'^Onyx', 'Onyx'), (r'MIBRAG|Saale Energie', 'EPH (MIBRAG, Saale)'),
          (r'Statkraft|VERBUND|TIWAG|Engie|ENGIE|Vorarlberger|Illwerke|Ørsted|Orsted|EDF|Electrabel', 'Versorger aus dem Ausland'),
          (r'Stadtwerk|SWM|RheinEnergie|Mainova|enercity|N-ERGIE|MVV|Trianel|Mark-E|Hamburger Energiewerke|BEW Berliner|SachsenEnergie|envia|Energie und Wasser|EWE|Thüga|Kraftwerke Mainz|DREWAG|GKM|Grosskraftwerk Mannheim|Gemeinschaftskraftwerk|Schluchseewerk|Kommunal|Wuppertaler|enviaM|Energieversorgung|Stadtentwässerung|Zweckverband|Abfall', 'Stadtwerke und Gemeinschaftswerke'),
          (r'BASF|thyssenkrupp|Salzgitter|Infraserv|K\+S|Solvay|PCK|Knapsack|Hüttenwerke|Evonik|Covestro|Bayer|Currenta|Dow|Raffinerie|Chemie|Papier|Zucker|InfraLeuna|Wacker|Volkswagen|Daimler|Mercedes|BMW|Aurubis|Arcelor|Stahl|SYNEQT|Südzucker|Holcim|Heidelberg', 'Industrie')]
TR = {'Braunkohle': 'braun', 'Steinkohle': 'stein', 'Erdgas': 'gas', 'Kernenergie': 'kern', 'Mineraloelprodukte': 'oel', 'Abfall': 'oel', 'Sonstige Energietraeger (nicht erneuerbar)': 'oel',
      'Grubengas': 'gas', 'Wasserstoff': 'gas', 'Biomasse': 'bio', 'Wasser': 'wasser', 'Pumpspeicher': 'speicher', 'Batteriespeicher': 'speicher', 'Wind (onshore)': 'wind_an', 'Wind (offshore)': 'wind_see',
      'SolareStrahlungsenergie': 'solar', 'Geothermie': 'bio', 'Waerme': 'oel'}


def gruppe(b):
    for rx, g in GRUPPE:
        if re.search(rx, b or ''): return g
    return 'Sonstige Betreiber' if b else None


aktiv = lambda s: s == 'InBetrieb' or 'reserve' in s.lower() or 'Reserve' in s or 'netztechnisches' in s
kap_g = collections.defaultdict(lambda: collections.defaultdict(float)); klein = collections.defaultdict(float); top_betr = collections.defaultdict(float)
bloecke, zeitreise = [], collections.defaultdict(lambda: collections.defaultdict(float))
wechsel = collections.defaultdict(lambda: collections.defaultdict(float))
for r in rows:
    tr = TR.get(r['Energietraeger'], 'oel'); mw = zahl(r['Nettonennleistung_MW']); st = r['Kraftwerksstatus']
    see = r['EinheitMastrNummer'].startswith('SEE')
    if aktiv(st):
        g = gruppe(r['Anlagenbetreiber']) if see else None
        if g: kap_g[g][tr] += mw; top_betr[r['Anlagenbetreiber']] += mw
        else: klein[tr] += mw
    if r['Energietraeger'] in ('Braunkohle', 'Steinkohle') and see and mw >= 50:
        bloecke.append({'n': r['Anzeigename'], 'b': r['Anlagenbetreiber'], 'g': gruppe(r['Anlagenbetreiber']), 't': tr, 'mw': r1(mw, 0), 'von': int(r['Jahr_Inbetriebnahme'] or 0) or None,
                        'bis': int(r['Jahr_Stilllegung'] or 0) or None, 'st': st, 'land': r['Bundesland']})
    if see and tr in ('braun', 'stein', 'gas', 'kern', 'oel', 'speicher', 'wasser', 'bio'):
        if r['Jahr_Inbetriebnahme'] and int(r['Jahr_Inbetriebnahme']) >= 2012: wechsel[int(r['Jahr_Inbetriebnahme'])][tr + '|neu'] += mw
        if r['Jahr_Stilllegung'] and 'stillgelegt' in st and int(r['Jahr_Stilllegung']) >= 2012: wechsel[int(r['Jahr_Stilllegung'])][tr + '|weg'] += mw
    if see and r['Jahr_Inbetriebnahme'] and tr in ('braun', 'stein', 'gas', 'kern', 'oel', 'speicher', 'wasser', 'bio'):
        a = int(r['Jahr_Inbetriebnahme']); e = int(r['Jahr_Stilllegung'] or 9999)
        if 'stillgelegt' in st and e == 9999: continue
        for j in range(max(a, 1960), min(e, dt.date.today().year + 1)):
            zeitreise[j][tr] += mw
# Erzeugung grob: Leistung × Volllaststunden je Träger aus den Stundendaten des letzten vollen Jahres
LJ = max(y for y in H if y < dt.date.today().year)
cap_ec = {'braun': 14.78, 'stein': 15.06, 'gas': 35.31, 'oel': 3.54 + 2.42, 'bio': 9.04, 'wasser': 5.32, 'wind_an': 72.48, 'wind_see': 11.76, 'solar': 121.81, 'kern': 0.0}
try:
    ip = S.get('https://api.energy-charts.info/installed_power', params={'country': 'de', 'time_step': 'yearly', 'installation_decommission': 'false'}, timeout=60).json()
    jj = [int(x) for x in ip['time']]; i_ = jj.index(LJ)
    nm = {'Fossil brown coal / lignite': 'braun', 'Fossil hard coal': 'stein', 'Fossil gas': 'gas', 'Biomass': 'bio', 'Hydro': 'wasser', 'Wind onshore': 'wind_an', 'Wind offshore': 'wind_see', 'Solar AC': 'solar', 'Nuclear': 'kern'}
    for p in ip['production_types']:
        if p['name'] in nm and p['data'][i_] is not None: cap_ec[nm[p['name']]] = p['data'][i_]
except Exception as e:
    print('installed_power', e)
energie = {k: float(np.nansum(H[LJ][k])) / 1e6 for k in Q}            # TWh
energie['wasser'] = energie['wasser']
flh = {k: (energie[k] * 1000 / cap_ec[k] if cap_ec.get(k) else 0) for k in Q}
flh['speicher'] = 0
ges_erz = sum(energie.values())
erz_g = {g: {k: r1(v * flh.get(k, 0) / 1000 / 1000, 2) for k, v in tr.items()} for g, tr in kap_g.items()}        # MW × h → TWh
out['konzerne'] = {'stand': stand, 'kap': {g: {k: r1(v, 0) for k, v in tr.items()} for g, tr in kap_g.items()}, 'klein': {k: r1(v, 0) for k, v in klein.items()},
                   'erz': erz_g, 'flh': {k: r1(v, 0) for k, v in flh.items()}, 'energie': {k: r1(v, 1) for k, v in energie.items()}, 'ges': r1(ges_erz, 1), 'jahr': LJ,
                   'top': sorted([[b, r1(v, 0)] for b, v in top_betr.items()], key=lambda x: -x[1])[:30]}
out['bloecke'] = sorted(bloecke, key=lambda b: (b['von'] or 0))
out['wechsel'] = {j: {k: r1(v / 1000, 2) for k, v in tr.items()} for j, tr in sorted(wechsel.items()) if j <= dt.date.today().year}
out['zeitreise'] = {j: {k: r1(v / 1000, 2) for k, v in tr.items()} for j, tr in sorted(zeitreise.items())}

# Europa-Geometrie und Schwerpunkte
eu = lade('geo/europa.json')


def schwerpunkt(dpath):
    best = None
    for ring in re.findall(r'M([^MZ]+)Z?', dpath):
        pts = np.array([[float(a) for a in p.split(',')] for p in ring.strip().split('L') if p.strip()])
        if len(pts) < 3: continue
        x, y = pts[:, 0], pts[:, 1]; a = 0.5 * np.sum(x * np.roll(y, -1) - np.roll(x, -1) * y)
        if abs(a) < 1e-9: continue
        cx = np.sum((x + np.roll(x, -1)) * (x * np.roll(y, -1) - np.roll(x, -1) * y)) / (6 * a)
        cy = np.sum((y + np.roll(y, -1)) * (x * np.roll(y, -1) - np.roll(x, -1) * y)) / (6 * a)
        if best is None or abs(a) > best[0]: best = (abs(a), cx, cy)
    return [round(best[1], 1), round(best[2], 1)] if best else None


out['europa'] = {'w': float(eu['width']), 'h': float(eu['height']), 'd': {k: v['d'] for k, v in eu['shapes'].items()}, 'mitte': {k: schwerpunkt(v['d']) for k, v in eu['shapes'].items()}}
out['stand'] = dt.date.today().isoformat()
json.dump(out, open(os.path.join(HIER, 'daten3.json'), 'w'), ensure_ascii=False, separators=(',', ':'))
print('Größe', os.path.getsize(os.path.join(HIER, 'daten3.json')) // 1024, 'KB')
print('Konzerne Leistung', {g: round(sum(v.values())) for g, v in kap_g.items()}, 'klein', round(sum(klein.values())))
print('Erzeugung', {g: round(sum(v.values()), 1) for g, v in erz_g.items()}, 'gesamt', round(ges_erz, 1))
print('FLH', {k: round(v) for k, v in flh.items()})
