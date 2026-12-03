"""Infrastruktur: europäisches Höchstspannungsnetz (OSM/PyPSA-Eur), Grenzleitungen, Nord-Süd-Schnitt, Windkraft-Hersteller,
Speicher nach Größe, Spannungsebenen. Mit python3 -I starten."""
import json, os, re, csv, math, time, collections, datetime as dt
import numpy as np, requests

HIER = os.path.dirname(os.path.abspath(__file__)); SP = HIER; NETZ = os.path.join(SP, 'dl', 'netz'); ROH = os.path.join(HIER, 'roh')
r1 = lambda v, n=1: None if v is None or (isinstance(v, float) and not math.isfinite(v)) else round(float(v), n)
S = requests.Session(); out = {}; csv.field_size_limit(10 ** 9)


def projektor(box, breite):
    lon0, lat0, lon1, lat1 = box; k = math.cos(math.radians((lat0 + lat1) / 2)); sx = breite / ((lon1 - lon0) * k)
    return lambda lon, lat: ((lon - lon0) * k * sx, (lat1 - lat) * sx)


EU_P = projektor((-11.0, 34.5, 32.0, 71.2), 600); DE_P = projektor((5.7, 47.2, 15.2, 55.1), 420)


def vereinfache(P, tol):
    if len(P) < 3: return P
    a, b = np.array(P[0]), np.array(P[-1]); d = b - a; n = np.hypot(*d) or 1e-9; Q = np.array(P) - a
    dist = np.abs(d[0] * Q[:, 1] - d[1] * Q[:, 0]) / n; i = int(np.argmax(dist))
    return vereinfache(P[:i + 1], tol)[:-1] + vereinfache(P[i:], tol) if dist[i] > tol else [P[0], P[-1]]


def geom(s):
    return [tuple(map(float, p.split())) for p in re.sub(r"^'?LINESTRING \(|\)'?$", '', s.strip()).split(',') if p.strip()]


busland = {}; busxy = {}
for r in csv.DictReader(open(os.path.join(NETZ, 'buses.csv'))):
    busland[r['bus_id']] = r['country']; busxy[r['bus_id']] = (float(r['x']), float(r['y']))
KL = lambda v: '220' if v < 300 else ('380' if v < 500 else '500+')
eu_pfade = collections.defaultdict(list); de_pfade = collections.defaultdict(list)
km = collections.defaultdict(lambda: collections.defaultdict(float)); grenz = collections.defaultdict(float); bau = collections.defaultdict(lambda: [0.0, 0.0])
schnitt = []; LAT = 51.0
for datei, dc in (('lines.csv', False), ('links.csv', True)):
    for r in csv.DictReader(open(os.path.join(NETZ, datei))):
        v = float(r['voltage'] or 0); cap = float((r.get('s_nom') if not dc else r.get('p_nom')) or 0); ln = float(r['length'] or 0) / 1000
        c0, c1 = busland.get(r['bus0'], '?'), busland.get(r['bus1'], '?'); uc = r.get('under_construction') == 't'
        kl = 'DC' if dc else KL(v); g = geom(r['geometry'] + ',' + ','.join(x for x in (r.get(None) or []) if x))
        if not g: continue
        if uc:
            bau[c0][0] += ln; bau[c0][1] += cap
        else:
            km[c0][kl] += ln * (0.5 if c0 != c1 else 1); km[c1][kl] += ln * (0.5 if c0 != c1 else 0)
            if c0 != c1 and '?' not in (c0, c1): grenz[tuple(sorted((c0, c1)))] += cap
        p = [EU_P(x, y) for x, y in g]; p = vereinfache(p, .35)
        eu_pfade[('bau' if uc else kl)].append('M' + 'L'.join(f'{x:.1f},{y:.1f}' for x, y in p))
        if 'DE' in (c0, c1) or all(5.5 < x < 15.5 and 47 < y < 55.2 for x, y in g[::max(1, len(g) // 5)]):
            q = vereinfache([DE_P(x, y) for x, y in g], .25)
            de_pfade[('bau' if uc else kl)].append('M' + 'L'.join(f'{x:.1f},{y:.1f}' for x, y in q))
        if c0 == c1 == 'DE' and not uc:
            y0, y1 = busxy.get(r['bus0'], (0, 0))[1], busxy.get(r['bus1'], (0, 0))[1]
            if (y0 - LAT) * (y1 - LAT) < 0: schnitt.append(cap)
out['netz_eu'] = {k: ''.join(v) for k, v in eu_pfade.items()}
out['netz_de'] = {k: ''.join(v) for k, v in de_pfade.items()}
out['netz_km'] = {c: {k: r1(v, 0) for k, v in d.items()} for c, d in km.items() if c != '?'}
out['grenz'] = [[a, b, r1(v, 0)] for (a, b), v in sorted(grenz.items(), key=lambda x: -x[1])]
out['bau'] = {c: [r1(v[0], 0), r1(v[1], 0)] for c, v in bau.items() if c != '?'}
out['knoten'] = dict(collections.Counter(busland.values()))
print('Netz', {k: len(v) // 1024 for k, v in out['netz_eu'].items()}, 'KB; DE', {k: len(v) // 1024 for k, v in out['netz_de'].items()})
print('DE km', out['netz_km'].get('DE'), 'Grenzen DE', [g for g in out['grenz'] if 'DE' in g[:2]][:12])
# Nord-Süd-Schnitt
wind = json.load(open(os.path.join(ROH, 'mastr_wind.json')))
nord = sum((e.get('Nettonennleistung') or 0) / 1000 for e in wind if (e.get('Breitengrad') or 0) > LAT or not e.get('Gemeindeschluessel'))
sued = sum((e.get('Nettonennleistung') or 0) / 1000 for e in wind if e.get('Breitengrad') and e['Breitengrad'] <= LAT)
out['schnitt'] = {'lat': LAT, 'kap': r1(sum(schnitt), 0), 'n': len(schnitt), 'wind_nord': r1(nord, 0), 'wind_sued': r1(sued, 0), 'y': r1(DE_P(10, LAT)[1], 1)}
print('Schnitt', out['schnitt'])

# Installierte Leistung je Land (Eurostat), für die Anbindungsquote
ES = 'https://ec.europa.eu/eurostat/api/dissemination/statistics/1.0/data/'
EU27 = ['AT', 'BE', 'BG', 'CY', 'CZ', 'DE', 'DK', 'EE', 'EL', 'ES', 'FI', 'FR', 'HR', 'HU', 'IE', 'IT', 'LT', 'LU', 'LV', 'MT', 'NL', 'PL', 'PT', 'RO', 'SE', 'SI', 'SK']
inst = {}
try:
    r = S.get(ES + 'nrg_inf_epc', params=[('unit', 'MW'), ('lastTimePeriod', '1')] + [('geo', g) for g in EU27], timeout=120).json()
    ids, size = r['id'], r['size']; inv = {d: {p: k for k, p in r['dimension'][d]['category']['index'].items()} for d in ids}
    print('epc Dimensionen', {d: list(inv[d].values())[:8] for d in ids if d not in ('geo', 'time')})
    for k, v in r['value'].items():
        k = int(k); pos = []
        for sz in reversed(size): pos.append(k % sz); k //= sz
        pos = dict(zip(ids, reversed(pos))); d = {x: inv[x][pos[x]] for x in ids}
        if all(d.get(x) in ('TOTAL', None) or x in ('geo', 'time', 'unit', 'freq') for x in d): inst[d['geo']] = v
except Exception as e:
    print('epc fehlt', e)
out['inst'] = {g: r1(v, 0) for g, v in inst.items()}
print('Installiert', len(inst), inst.get('DE'))

# ── Windkraft: Hersteller, Nabenhöhe, Rotor, Spannungsebene ──
U = 'https://www.marktstammdatenregister.de/MaStR/Einheit/EinheitJson/GetErweiterteOeffentlicheEinheitStromerzeugung'
wf = os.path.join(ROH, 'mastr_wind_voll.json')
if not os.path.exists(wf):
    alle, seite = [], 1
    while True:
        for v in range(4):
            try: d = S.get(U, params={'sort': '', 'page': seite, 'pageSize': 5000, 'group': '', 'filter': "Energieträger~eq~'2497'~and~Betriebs-Status~eq~'35'"}, timeout=180).json(); break
            except Exception as e: print('retry', e); time.sleep(5)
        alle += [{k: e.get(k) for k in ('Nettonennleistung', 'InbetriebnahmeDatum', 'HerstellerWindenergieanlageBezeichnung', 'Typenbezeichnung', 'NabenhoeheWindenergieanlage', 'RotordurchmesserWindenergieanlage', 'SpannungsebenenNamen', 'Gemeindeschluessel', 'Bundesland', 'Lage')} for e in d['Data']]
        print('Wind', len(alle), d['Total'], flush=True)
        if len(alle) >= d['Total'] or not d['Data']: break
        seite += 1; time.sleep(1.5)
    json.dump(alle, open(wf, 'w'))
W = json.load(open(wf))
HER = [(r'ENERCON', 'Enercon', 'DE'), (r'Vestas|NEG Micon|Micon', 'Vestas', 'DK'), (r'Siemens|Gamesa|Bonus', 'Siemens Gamesa', 'DE/ES'), (r'Nordex|Acciona', 'Nordex', 'DE'),
       (r'REpower|Senvion', 'Senvion (REpower)', 'DE'), (r'General Electric|GE |GE Wind|GE Renewable|Tacke', 'GE', 'US'), (r'Vensys|Goldwind', 'Vensys/Goldwind', 'CN'), (r'Mingyang|MingYang|Sany|Envision|Windey', 'andere chinesische', 'CN'),
       (r'Fuhrländer|Fuhrlaender', 'Fuhrländer', 'DE'), (r'eno energy|eno ', 'eno energy', 'DE'), (r'DeWind|Kenersys|Südwind|AN Windenergie|Nordtank|Lagerwey', 'weitere europäische', 'EU')]
def hersteller(s):
    for rx, n, l in HER:
        if re.search(rx, s or '', re.I): return n, l
    return ('unbekannt / sonstige', '?')
datum = lambda d: (dt.date(1970, 1, 1) + dt.timedelta(milliseconds=int(re.findall(r'-?\d+', d)[0]))) if d else None
H = collections.defaultdict(lambda: collections.defaultdict(float)); HL = collections.defaultdict(float); nab = collections.defaultdict(list); rot = collections.defaultdict(list)
span = collections.defaultdict(lambda: [0, 0.0]); hersteller_mw = collections.defaultdict(float); herk = {}
for e in W:
    d = datum(e.get('InbetriebnahmeDatum')); mw = (e.get('Nettonennleistung') or 0) / 1000
    if not d: continue
    n, l = hersteller(e.get('HerstellerWindenergieanlageBezeichnung')); herk[n] = l
    H[d.year][n] += mw; hersteller_mw[n] += mw
    if e.get('NabenhoeheWindenergieanlage') and 20 < e['NabenhoeheWindenergieanlage'] < 260 and not e.get('Lage', '') == 'See': nab[d.year].append(e['NabenhoeheWindenergieanlage'])
    if e.get('RotordurchmesserWindenergieanlage') and 10 < e['RotordurchmesserWindenergieanlage'] < 260: rot[d.year].append(e['RotordurchmesserWindenergieanlage'])
    sp = e.get('SpannungsebenenNamen') or 'unbekannt'; span[sp][0] += 1; span[sp][1] += mw
JH = list(range(2000, dt.date.today().year + 1)); NAMEN = sorted(hersteller_mw, key=lambda n: -hersteller_mw[n])
out['hersteller'] = {'jahre': JH, 'namen': NAMEN, 'herkunft': herk, 'mw': {n: [r1(H[j][n], 0) for j in JH] for n in NAMEN}, 'gesamt': {n: r1(v, 0) for n, v in hersteller_mw.items()}}
out['groesse'] = {'jahre': JH, 'nabe': [r1(np.median(nab[j]), 0) if len(nab[j]) > 10 else None for j in JH], 'rotor': [r1(np.median(rot[j]), 0) if len(rot[j]) > 10 else None for j in JH]}
out['span_wind'] = {k: [v[0], r1(v[1], 0)] for k, v in span.items()}
print('Hersteller', {n: r1(v / 1000, 1) for n, v in sorted(hersteller_mw.items(), key=lambda x: -x[1])}, out['span_wind'])

# ── Speicher nach Größe (Trefferzahlen aus dem Register) ──
def zahl(f):
    for v in range(4):
        try: return S.get(U, params={'sort': '', 'page': 1, 'pageSize': 1, 'group': '', 'filter': f}, timeout=90).json()['Total']
        except Exception as e: time.sleep(4)
STUFEN = [('bis 30 kW (Heimspeicher)', None, 30), ('30–1.000 kW (Gewerbe)', 30, 1000), ('1–10 MW', 1000, 10000), ('über 10 MW (Großspeicher)', 10000, None)]
sp = []
for lbl, lo, hi in STUFEN:
    f = "Energieträger~eq~'2496'~and~Betriebs-Status~eq~'35'"
    if lo is not None: f += f"~and~Nettonennleistung der Einheit~gt~'{lo}'"
    if hi is not None: f += f"~and~Nettonennleistung der Einheit~lt~'{hi}'"
    sp.append([lbl, zahl(f)]); time.sleep(1)
out['speicher'] = sp
print('Speicher', sp)
# große Speicher ab 10 MW nach Jahr
mg = json.load(open(os.path.join(ROH, 'mastr_gross.json'))); gs = collections.defaultdict(float)
for e in mg:
    if e.get('EnergietraegerName') == 'Speicher':
        d = datum(e.get('InbetriebnahmeDatum'))
        if d: gs[d.year] += (e.get('Nettonennleistung') or 0) / 1000
out['speicher_gross'] = {j: r1(v, 0) for j, v in sorted(gs.items()) if j >= 2010}
# Spannungsebenen der großen Anlagen (Kraftwerksliste)
t = open(os.path.join(SP, 'dl', 'kwl.csv'), encoding='latin1').read(); rows = list(csv.DictReader(io_ := __import__('io').StringIO(t[t.index('EinheitMastrNummer'):]), delimiter=';'))
zl = lambda s: float((s or '0').replace('.', '').replace(',', '.') or 0)
se = collections.defaultdict(lambda: collections.defaultdict(float))
for r in rows:
    if r['Kraftwerksstatus'] != 'InBetrieb' or not r['EinheitMastrNummer'].startswith('SEE'): continue
    se[r['Spannungsebene'] or 'unbekannt'][r['Energietraeger']] += zl(r['Nettonennleistung_MW'])
out['span_gross'] = {k: {t_: r1(v, 0) for t_, v in d.items()} for k, d in se.items()}
print('Spannung gross', {k: r1(sum(v.values()), 0) for k, v in se.items()})

eu = json.load(open(os.path.normpath(os.path.join(os.path.dirname(os.path.abspath(__file__)), '..', '..')) + '/data/geo/europa.json')); de = json.load(open(os.path.normpath(os.path.join(os.path.dirname(os.path.abspath(__file__)), '..', '..')) + '/data/geo/kreise.json'))
out['eugeo'] = {'w': float(eu['width']), 'h': float(eu['height']), 'd': {k: v['d'] for k, v in eu['shapes'].items()}}
out['degeo'] = {'w': de['width'], 'h': de['height'], 'laender': de.get('laender', '')}
out['stand'] = dt.date.today().isoformat()
json.dump(out, open(os.path.join(HIER, 'daten9.json'), 'w'), ensure_ascii=False, separators=(',', ':'))
print('Größe', os.path.getsize(os.path.join(HIER, 'daten9.json')) // 1024, 'KB')
